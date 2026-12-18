"""Read-only on-site acceptance evidence for one explicitly selected candidate.

Checks a fresh production Gateway heartbeat and per-machine latest telemetry,
receipt and snapshot agreement. Does not generate telemetry, alter any queue,
commission machinery, sign in a user, or claim physical/UI acceptance.
"""
from __future__ import annotations

import argparse
from getpass import getpass
import hmac
import json
import re
from pathlib import Path
import sys

import httpx
import psycopg
from sqlalchemy import create_engine, text
from sqlalchemy.engine import make_url
from sqlalchemy.pool import NullPool

from backend.scripts import candidate_release as release, supabase_activate as activate
from backend.scripts import supabase_candidate as candidate, supabase_gateway_register as registry
from backend.scripts import supabase_service as service
from backend.scripts.supabase_vault import Vault


class AcceptanceError(ValueError):
    pass


def query(conn,sql,**params):
    return conn.execute(text(sql),params)


def freshness(value,now,seconds):
    if value is None:
        return False
    age=(now-value).total_seconds()
    # Strict freshness based on database clock; allow small transport clock skew.
    return -5<=age<=seconds


def inspect_db(conn,manifest,hashed,seconds,*,expected_database="postgres"):
    if type(seconds) is not int or not 10<=seconds<=300:
        raise AcceptanceError("freshness_seconds_10_to_300_required")
    if conn.dialect.name!="postgresql" or not conn.in_transaction():
        raise AcceptanceError("explicit_postgresql_transaction_required")
    query(conn,"SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY")
    query(conn,"SET LOCAL statement_timeout TO '15s'")
    query(conn,"SET LOCAL lock_timeout TO '3s'")
    query(conn,"SET LOCAL search_path TO public")
    identity=query(conn,"""SELECT current_database(),current_user,session_user,
        rolsuper,rolbypassrls,rolcreatedb,rolcreaterole,rolreplication,
        EXISTS(SELECT 1 FROM pg_auth_members WHERE member=r.oid)
        FROM pg_roles r WHERE rolname=current_user""").one_or_none()
    if identity is None or tuple(identity[:3])!=(expected_database,"erp_runtime","erp_runtime") or any(identity[3:]):
        raise AcceptanceError("restricted_runtime_identity_required")
    p={key:manifest[key] for key in ("tenant_id","factory_id","gateway_id")}
    g=query(conn,"""SELECT g.credential_hash FROM public.gateways g
        JOIN public.tenants t ON t.id=g.tenant_id
        JOIN public.factories f ON f.id=g.factory_id AND f.tenant_id=t.id
        WHERE g.tenant_id=:tenant_id AND g.factory_id=:factory_id AND g.id=:gateway_id
        AND g.revoked_at IS NULL AND t.is_active AND f.is_active""",**p).scalar_one_or_none()
    if not isinstance(g,str) or not hmac.compare_digest(g,hashed):
        raise AcceptanceError("gateway_scope_or_token_mismatch")
    # Require the exact registered non-secret manifest and known scope.
    audit=query(conn,"""SELECT details_json FROM public.audit_logs
        WHERE tenant_id=:tenant_id AND resource_id=:gateway_id
        AND action='candidate.gateway_registered' AND resource_type='gateway'""",
        tenant_id=p["tenant_id"],gateway_id=p["gateway_id"]).all()
    if len(audit)!=1 or audit[0][0].get("manifest_sha256")!=registry.digest(manifest):
        raise AcceptanceError("registered_manifest_mismatch")
    machines={m["machine_id"] for m in manifest["machines"]}
    actual=set(query(conn,"""SELECT id FROM public.machines WHERE tenant_id=:tenant_id
        AND factory_id=:factory_id AND gateway_id=:gateway_id AND is_active""",**p).scalars())
    if actual!=machines:
        raise AcceptanceError("registered_machine_scope_mismatch")
    for table,row in registry.specs(manifest,hashed):
        # Only constant table/column identifiers from registry.specs, bound values.
        columns=",".join(f'"{name}"' for name in row)
        found=query(conn,f"SELECT {columns} FROM public.{table} WHERE id=:id",id=row["id"]).mappings().one_or_none()
        if found is None or dict(found)!=row:
            raise AcceptanceError("registered_machine_or_tag_mapping_changed")
    now=query(conn,"SELECT transaction_timestamp()").scalar_one()
    heartbeat=query(conn,"""SELECT observed_at,online,pending_count,details_json FROM public.gateway_health
        WHERE tenant_id=:tenant_id AND gateway_id=:gateway_id
        ORDER BY observed_at DESC,id DESC LIMIT 1""",tenant_id=p["tenant_id"],gateway_id=p["gateway_id"]).one_or_none()
    heartbeat_ok=False
    pending=None
    if heartbeat is not None:
        observed,online,pending,details=heartbeat
        heartbeat_ok=bool(online is True and freshness(observed,now,min(90,seconds))
            and type(pending) is int and pending>=0 and isinstance(details,dict)
            and all(type(details.get(k)) is int and details[k]==0 for k in ("error_queue","blocked_pending")))
    evidence=[]
    for mid in sorted(machines):
        row=query(conn,"""SELECT s.timestamp,t.received_at,r.accepted_at,s.source,s.quality,
            t.timestamp=s.timestamp AND t.source=s.source AND t.quality=s.quality
                AND t.values_json=s.values_json AS exact_snapshot,
            r.disposition,r.payload_hash,
            jsonb_typeof(s.values_json->'temperature_actual')='number' AS temperature_numeric
            FROM public.machine_latest_values s
            JOIN public.telemetry t ON t.message_id=s.message_id AND t.tenant_id=s.tenant_id
                AND t.factory_id=s.factory_id AND t.gateway_id=s.gateway_id AND t.machine_id=s.machine_id
            JOIN public.telemetry_ingestion_receipts r ON r.message_id=t.message_id AND r.tenant_id=t.tenant_id
                AND r.factory_id=t.factory_id AND r.gateway_id=t.gateway_id
            WHERE s.tenant_id=:tenant_id AND s.factory_id=:factory_id AND s.gateway_id=:gateway_id
                AND s.machine_id=:machine_id""",**p,machine_id=mid).one_or_none()
        if row is None:
            evidence.append({"machine_id":mid,"passed":False,"reason":"missing_matching_snapshot_telemetry_receipt"})
            continue
        stamp,received,accepted,source,quality,exact,disposition,payload_hash,numeric=row
        ok=bool(all(freshness(v,now,seconds) for v in (stamp,received,accepted))
                and source=="opcua" and quality=="GOOD" and exact is True and disposition=="inserted"
                and isinstance(payload_hash,str) and re.fullmatch("[0-9a-f]{64}",payload_hash) and numeric is True)
        evidence.append({"machine_id":mid,"passed":ok,
            "reason":"fresh_matching_opcua_evidence" if ok else "stale_bad_or_inconsistent_evidence"})
    return {"database_evidence_passed":heartbeat_ok and all(r["passed"] for r in evidence),
            "heartbeat_passed":heartbeat_ok,"pending_count":pending,
            "machine_count":len(evidence),"machines":evidence,"freshness_seconds":seconds,
            "database_writes_performed":False}


def verify_http_gateway(origin,manifest,token):
    p={key:manifest[key] for key in ("tenant_id","factory_id","gateway_id")}
    with httpx.Client(base_url=origin,timeout=8,verify=True,follow_redirects=False,trust_env=False,
                      headers={"Accept-Encoding":"identity"}) as client:
        with client.stream("POST","/api/gateway/verify",json=p,headers={"X-Gateway-Token":token}) as response:
            if response.status_code!=200 or response.headers.get("Content-Encoding","identity").lower()!="identity":
                raise AcceptanceError("public_gateway_verification_failed")
            body=bytearray()
            for chunk in response.iter_bytes():
                body.extend(chunk)
                if len(body)>16384:
                    raise AcceptanceError("public_gateway_verification_failed")
            if json.loads(body)!={"authorized":True,**p}:
                raise AcceptanceError("public_gateway_verification_failed")


def accept(raw,root,manifest,token,confirmation,seconds=90):
    report={"ok":False,"production_accepted":False,
            "physical_plc_or_authenticated_browser_verified":False,"writes_performed":False}
    engine=None
    stage="configuration"
    try:
        cfg=candidate.validate(raw)
        activate.guard(cfg)
        opened=release.read_release(root)
        manifest=registry.validate_manifest(manifest,cfg.project_ref)
        if opened["project_ref"]!=cfg.project_ref or opened["origin"]!=manifest["backend_url"]:
            raise AcceptanceError("candidate_release_registry_target_mismatch")
        expected=f"AUDIT {cfg.project_ref} {manifest['gateway_id']} {opened['origin']}"
        if confirmation!=expected:
            raise AcceptanceError("exact_acceptance_confirmation_required")
        if type(seconds) is not int or not 10<=seconds<=300:
            raise AcceptanceError("freshness_seconds_10_to_300_required")
        hashed=registry.token_digest(token)
        stage="database"
        url=make_url(cfg.database_url)
        def connect():
            return psycopg.connect(host=cfg.db_host,port=5432,dbname="postgres",user=url.username,
                password=url.password,sslmode="verify-full",sslrootcert=cfg.ca,connect_timeout=8,
                options="-c default_transaction_read_only=on -c statement_timeout=15000 -c lock_timeout=3000",
                application_name="erp-site-acceptance-readonly")
        engine=create_engine("postgresql+psycopg://",creator=connect,poolclass=NullPool,hide_parameters=True)
        with engine.connect() as conn,conn.begin() as tx:
            report.update(inspect_db(conn,manifest,hashed,seconds))
            tx.rollback()
        stage="public_https"
        public=service.public_check(root)
        if any(public.get(k)!=opened[k] for k in ("project_ref","artifact_sha256")) or release.read_release(root)!=opened:
            raise AcceptanceError("public_release_identity_changed")
        stage="public_gateway_verify"
        # Token was matched against the exact candidate's DB before sending, and
        # the HTTPS endpoint proved the expected project/public artifact binding.
        verify_http_gateway(opened["origin"],manifest,token)
        report.update(stage="complete",ok=report["database_evidence_passed"],
                      public_https_verified=True,public_gateway_verified=True)
    except (AcceptanceError,activate.ActivationError,candidate.InvalidCandidate,registry.RegistrationError,
            release.ReleaseError,service.ServiceError) as exc:
        report.update(stage=stage,error=str(exc))
    except Exception:
        report.update(stage=stage,error="site_acceptance_check_failed")
    finally:
        if engine is not None: engine.dispose()
    return report


def main():
    p=argparse.ArgumentParser(description="Read-only evidence for a running pilot customer site")
    p.add_argument("profile")
    p.add_argument("release",type=Path)
    p.add_argument("registry",type=Path)
    p.add_argument("--fresh-seconds",type=int,default=90)
    a=p.parse_args()
    try:
        if not sys.stdin.isatty() or not sys.stderr.isatty():
            raise AcceptanceError("interactive_terminal_required")
        opened=release.read_release(a.release.absolute())
        if opened["profile"]!=a.profile:
            raise AcceptanceError("release_profile_mismatch")
        vault=Vault()
        payload=vault.load(a.profile,getpass("Profile passphrase: "))
        with vault.materialize(payload) as raw:
            m=registry.validate_manifest(registry.read_manifest(a.registry),raw["project_ref"])
            phrase=f"AUDIT {raw['project_ref']} {m['gateway_id']} {opened['origin']}"
            confirmation=input(f"Type {phrase}: ")
            token=getpass("Gateway token (not saved): ")
            result=accept(raw,a.release.absolute(),m,token,confirmation,a.fresh_seconds)
    except (Exception,KeyboardInterrupt):
        result={"ok":False,"production_accepted":False,"error":"profile_or_input_failed"}
    print(json.dumps(result,sort_keys=True))
    return 0 if result["ok"] else 1


if __name__=="__main__":
    raise SystemExit(main())
