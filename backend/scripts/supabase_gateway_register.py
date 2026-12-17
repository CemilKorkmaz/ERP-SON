"""Register a new candidate Gateway/PLC and read-only machine mappings.

Explicit operator action on a prepared customer project, never a deployment or
a credential distributor. No mutation of existing registrations, queues or keys.
"""
from __future__ import annotations

import argparse
from getpass import getpass
import hashlib
import hmac
import json
from pathlib import Path
import re
import sys
from uuid import UUID, uuid5

import psycopg
from sqlalchemy import create_engine
from sqlalchemy.pool import NullPool

from backend.scripts import supabase_access as access, supabase_activate as activate
from backend.scripts import supabase_candidate as candidate, supabase_prepare as prepare
from backend.scripts.supabase_vault import Vault
from windows.commissioning import validate_config


class RegistrationError(ValueError):
    pass


MAX_JSON = 262144
FIELDS = {"project_ref","tenant_id","factory_id","gateway_id","gateway_name","plc_id",
          "plc_name","backend_url","endpoint","application_uri","poll_interval_seconds","machines"}
TAG_META = {
    "temperature_actual": ("Anlık sıcaklık","float","degC"),
    "temperature_target": ("Hedef sıcaklık","float","degC"),
    "burner_active": ("Brülör durumu","boolean",None),
    "gas_total_nm3": ("Toplam gaz tüketimi","float","Nm3"),
    "energy_total_kwh": ("Toplam enerji","float","kWh"),
    "machine_state": ("Makine durumu","string",None),
    "alarm_active": ("Alarm durumu","boolean",None),
    "sensor_quality": ("Sensör kalitesi","string",None),
}


def identifier(value):
    try:
        parsed = UUID(value)
        if str(parsed) != value or parsed.version != 4:
            raise ValueError
    except (TypeError,ValueError,AttributeError):
        raise RegistrationError("canonical_uuid4_required") from None
    return value


def label(value,maximum):
    if (not isinstance(value,str) or value!=value.strip() or not 2<=len(value)<=maximum
            or any(ord(c)<32 or ord(c)==127 for c in value)):
        raise RegistrationError("invalid_registry_name")
    return value


def digest(manifest):
    return hashlib.sha256(json.dumps(manifest,sort_keys=True,separators=(",",":"),ensure_ascii=True).encode()).hexdigest()


def validate_manifest(raw,ref):
    if not isinstance(raw,dict) or set(raw)!=FIELDS or raw["project_ref"]!=ref:
        raise RegistrationError("manifest_fields_or_project_mismatch")
    for key in ("tenant_id","factory_id","gateway_id","plc_id"):
        identifier(raw[key])
    ids={raw[k] for k in ("tenant_id","factory_id","gateway_id","plc_id")}
    if len(ids)!=4:
        raise RegistrationError("duplicate_registry_id")
    label(raw["gateway_name"],160)
    label(raw["plc_name"],160)
    if activate.validate_origin(raw["backend_url"])!=raw["backend_url"]:
        raise RegistrationError("canonical_https_origin_required")
    if not isinstance(raw["endpoint"],str) or len(raw["endpoint"])>500:
        raise RegistrationError("invalid_plc_endpoint")
    machines=raw["machines"]
    if not isinstance(machines,list) or not 1<=len(machines)<=32:
        raise RegistrationError("invalid_machine_count")
    names=set()
    for machine in machines:
        if not isinstance(machine,dict) or set(machine)!={"machine_id","name","machine_type","tags"}:
            raise RegistrationError("invalid_machine_fields")
        mid=identifier(machine["machine_id"])
        name=label(machine["name"],200).casefold()
        label(machine["machine_type"],80)
        if mid in ids or name in names:
            raise RegistrationError("duplicate_machine")
        names.add(name)
        ids.add(mid)
    profile=draft_profile(raw)
    try:
        validate_config(profile,draft=True)
    except Exception:
        raise RegistrationError("invalid_gateway_draft") from None
    nodes=set()
    for machine in machines:
        for tag in machine["tags"]:
            if len(tag["node_id"])>500 or tag["node_id"] in nodes:
                raise RegistrationError("duplicate_or_oversized_node_id")
            nodes.add(tag["node_id"])
    return raw


def draft_profile(manifest):
    # Certificate and private key paths are selected on the actual Windows PC.
    return {**{k:manifest[k] for k in ("tenant_id","factory_id","gateway_id","endpoint",
                "backend_url","application_uri","poll_interval_seconds")},
            "client_certificate":"","client_private_key":"","server_certificate":"","https_ca_file":None,
            "machines":[{"machine_id":m["machine_id"],"tags":m["tags"]} for m in manifest["machines"]]}


def token_digest(token):
    # Use a separately generated high-entropy random URL-safe password-manager
    # value (32 random bytes or more). Never echo or export it.
    if not isinstance(token,str) or not re.fullmatch(r"[A-Za-z0-9_-]{43,128}",token):
        raise RegistrationError("strong_random_gateway_token_required")
    return hashlib.sha256(token.encode("ascii")).hexdigest()


def stable_id(namespace,name):
    return str(uuid5(UUID(namespace),name))


def specs(manifest,token_hash):
    # SQL table/column identifiers below are fixed source constants. The manifest
    # contributes bound values only. No admin privileges are granted to runtime.
    t,f,g,p=(manifest[k] for k in ("tenant_id","factory_id","gateway_id","plc_id"))
    yield "gateways",dict(id=g,tenant_id=t,factory_id=f,name=manifest["gateway_name"],
                         credential_hash=token_hash,revoked_at=None)
    yield "plc_devices",dict(id=p,tenant_id=t,factory_id=f,gateway_id=g,name=manifest["plc_name"],
                            protocol="opcua",endpoint=manifest["endpoint"],is_read_only=True)
    for m in manifest["machines"]:
        mid=m["machine_id"]
        yield "machines",dict(id=mid,tenant_id=t,factory_id=f,gateway_id=g,plc_device_id=p,
                             name=m["name"],machine_type=m["machine_type"],is_active=True)
        for tag in m["tags"]:
            name=tag["name"]
            title,kind,unit=TAG_META[name]
            tid=stable_id(mid,"tag/"+name)
            yield "tags",dict(id=tid,tenant_id=t,machine_id=mid,name=name,display_name=title,
                             data_type=kind,unit=unit,sample_interval_ms=manifest["poll_interval_seconds"]*1000,
                             scale=1,offset=0,history_enabled=True,is_active=True)
            yield "tag_mappings",dict(id=stable_id(mid,"mapping/"+name),tenant_id=t,machine_id=mid,
                                     tag_id=tid,plc_device_id=p,node_id=tag["node_id"],mapping_version=1)


def _query(conn,sql,**params):
    return access._query(conn,sql,**params)


def register(conn,manifest,*,apply,token_hash=None,expected_database="postgres"):
    """Caller owns transaction. Default is strict read-only; no partial setup."""
    access._role_and_schema(conn,expected_database,apply)
    if access._runtime_policy_state(conn)!="installed":
        raise RegistrationError("runtime_grants_required_first")
    access._privileges(conn,exact=True)
    t,f,g,p=(manifest[k] for k in ("tenant_id","factory_id","gateway_id","plc_id"))
    if not _query(conn,"""SELECT EXISTS(SELECT 1 FROM public.factories f JOIN public.tenants t
        ON t.id=f.tenant_id WHERE t.id=:t AND f.id=:f AND t.is_active AND f.is_active)""",t=t,f=f).scalar_one():
        raise RegistrationError("active_factory_scope_required")
    if not _query(conn,"SELECT EXISTS(SELECT 1 FROM public.profiles WHERE is_active AND is_platform_admin)").scalar_one():
        raise RegistrationError("first_admin_required")
    if apply and (not isinstance(token_hash,str) or not re.fullmatch(r"[0-9a-f]{64}",token_hash)):
        raise RegistrationError("gateway_token_hash_required")
    if token_hash and _query(conn,"SELECT EXISTS(SELECT 1 FROM public.gateways WHERE credential_hash=:h AND id<>:g)",
                              h=token_hash,g=g).scalar_one():
        raise RegistrationError("gateway_token_already_in_use")
    existing=_query(conn,"SELECT credential_hash FROM public.gateways WHERE id=:g",g=g).one_or_none()
    if existing is not None:
        if not isinstance(existing[0],str) or not re.fullmatch(r"[0-9a-f]{64}",existing[0]):
            raise RegistrationError("existing_gateway_conflict")
        if token_hash and not hmac.compare_digest(token_hash,existing[0]):
            raise RegistrationError("existing_gateway_token_mismatch")
        token_hash=existing[0]
    records=list(specs(manifest,token_hash))
    for table,row in records:
        columns=",".join(f'"{k}"' for k in row)
        found=_query(conn,f"SELECT {columns} FROM public.{table} WHERE id=:id",id=row["id"]).mappings().one_or_none()
        if existing is None and found is not None:
            raise RegistrationError("registry_id_collision")
        if existing is not None and (found is None or dict(found)!=row):
            raise RegistrationError("existing_registry_differs")
    aid=stable_id(g,"candidate.gateway_registered")
    details={"manifest_sha256":digest(manifest),"factory_id":f,"plc_id":p,
             "origin":manifest["backend_url"],"operator":"candidate_postgres_cli"}
    audit=_query(conn,"""SELECT tenant_id,user_id,action,resource_type,resource_id,details_json
        FROM public.audit_logs WHERE id=:id""",id=aid).one_or_none()
    if existing is not None:
        if audit is None or tuple(audit)!=(t,None,"candidate.gateway_registered","gateway",g,details):
            raise RegistrationError("existing_registration_audit_mismatch")
        expected_machines={m["machine_id"] for m in manifest["machines"]}
        if set(_query(conn,"SELECT id FROM public.machines WHERE gateway_id=:g OR plc_device_id=:p",
                      g=g,p=p).scalars())!=expected_machines:
            raise RegistrationError("existing_machine_scope_differs")
        if set(_query(conn,"SELECT id FROM public.plc_devices WHERE gateway_id=:g",g=g).scalars())!={p}:
            raise RegistrationError("existing_plc_scope_differs")
        for m in manifest["machines"]:
            mid=m["machine_id"]
            if set(_query(conn,"SELECT id FROM public.tags WHERE machine_id=:id",id=mid).scalars())!={stable_id(mid,"tag/"+v["name"]) for v in m["tags"]} or set(_query(conn,"SELECT id FROM public.tag_mappings WHERE machine_id=:id",id=mid).scalars())!={stable_id(mid,"mapping/"+v["name"]) for v in m["tags"]}:
                raise RegistrationError("existing_tag_scope_differs")
        state="already_registered"
    else:
        if audit is not None:
            raise RegistrationError("registration_audit_id_collision")
        if _query(conn,"""SELECT EXISTS(SELECT 1 FROM public.gateways WHERE tenant_id=:t
            AND factory_id=:f AND lower(name)=lower(:name))""",t=t,f=f,name=manifest["gateway_name"]).scalar_one():
            raise RegistrationError("gateway_name_already_in_use")
        if _query(conn,"""SELECT EXISTS(SELECT 1 FROM public.plc_devices WHERE tenant_id=:t
            AND factory_id=:f AND endpoint=:endpoint)""",t=t,f=f,endpoint=manifest["endpoint"]).scalar_one():
            raise RegistrationError("plc_endpoint_already_registered")
        for m in manifest["machines"]:
            if _query(conn,"""SELECT EXISTS(SELECT 1 FROM public.machines WHERE tenant_id=:t
                AND factory_id=:f AND lower(name)=lower(:name))""",t=t,f=f,name=m["name"]).scalar_one():
                raise RegistrationError("machine_name_already_in_use")
        state="ready_to_register"
        if apply:
            for table,row in records:
                columns=",".join(f'"{k}"' for k in row)
                values=",".join(":"+k for k in row)
                # Only these models have a created_at column; DB migrations
                # do not require ORM defaults when using explicit SQL.
                if table in ("gateways","machines"):
                    columns+=",created_at"
                    values+=",now()"
                _query(conn,f"INSERT INTO public.{table}({columns}) VALUES ({values})",**row)
            _query(conn,"""INSERT INTO public.audit_logs(id,tenant_id,user_id,action,resource_type,
                resource_id,occurred_at,details_json) VALUES (:id,:t,NULL,'candidate.gateway_registered',
                'gateway',:g,now(),CAST(:details AS jsonb))""",id=aid,t=t,g=g,details=json.dumps(details))
            state="registered"
    return {"state":state,"changed":state=="registered","tenant_id":t,"factory_id":f,
            "gateway_id":g,"plc_id":p,"machine_count":len(manifest["machines"]),
            "tag_count":sum(len(m["tags"]) for m in manifest["machines"]),"manifest_sha256":digest(manifest)}


def setup(raw,manifest,admin_dsn,confirmation,*,apply=False,token=None):
    report={"ok":False,"commit_status":"not_attempted","active_configuration_changed":False,
            "credentials_saved":False,"telemetry_written":False,"gateway_started":False}
    engine=None
    stage="configuration"
    try:
        cfg=candidate.validate(raw)
        activate.guard(cfg)
        manifest=validate_manifest(manifest,cfg.project_ref)
        expected=f"{'REGISTER' if apply else 'PLAN REGISTER'} {cfg.project_ref} {manifest['gateway_id']} {digest(manifest)}"
        if confirmation!=expected:
            raise RegistrationError("exact_manifest_confirmation_required")
        hashed=token_digest(token) if apply else None
        admin=prepare.verify_target(cfg,admin_dsn,f"{'PREPARE' if apply else 'PLAN'} {cfg.project_ref}",apply)
        stage="candidate_preflight"
        candidate.probe_api(cfg)
        if not candidate.probe_database(cfg).get("schema_checks_passed"):
            raise RegistrationError("candidate_schema_checks_failed")
        stage="admin_database"
        def connect():
            return psycopg.connect(host=cfg.db_host,port=5432,dbname="postgres",
                user=admin.username,password=admin.password,sslmode="verify-full",sslrootcert=cfg.ca,
                connect_timeout=8,application_name="erp-candidate-gateway-registration",
                options=("-c search_path=public -c statement_timeout=60000 -c lock_timeout=3000"
                         + (" -c default_transaction_read_only=on" if not apply else "")))
        engine=create_engine("postgresql+psycopg://",creator=connect,poolclass=NullPool,hide_parameters=True)
        with engine.connect() as conn,conn.begin() as tx:
            stage="registry"
            result=register(conn,manifest,apply=apply,token_hash=hashed)
            if result["changed"]:
                report["commit_status"]="unknown"
                tx.commit()
                report["commit_status"]="committed"
            else:
                tx.rollback()
                report["commit_status"]="no_changes"
        report.update(result,ok=True,stage="complete")
    except (RegistrationError,activate.ActivationError,access.AccessError,prepare.PreparationError,candidate.InvalidCandidate) as exc:
        report.update(stage=stage,error=str(exc))
    except Exception:
        report.update(stage=stage,error="registration_failed_check_target_before_retry")
    finally:
        if engine is not None:
            engine.dispose()
    return report


def read_manifest(path):
    with Path(path).open("rb") as stream:
        body=stream.read(MAX_JSON+1)
    if len(body)>MAX_JSON:
        raise RegistrationError("manifest_too_large")
    def strict_pairs(items):
        result={}
        for key,value in items:
            if key in result:
                raise RegistrationError("duplicate_manifest_key")
            result[key]=value
        return result
    return json.loads(body,object_pairs_hook=strict_pairs)


def export_draft(path,manifest):
    # Exclusive creation. No overwrites and no token, CA, key or DSN in draft.
    with Path(path).open("x",encoding="utf-8") as stream:
        json.dump(draft_profile(manifest),stream,indent=2,ensure_ascii=False)
        stream.write("\n")


def main():
    parser=argparse.ArgumentParser(description="Plan/register one new candidate Gateway and PLC")
    parser.add_argument("profile")
    parser.add_argument("manifest",type=Path)
    parser.add_argument("--apply",action="store_true")
    parser.add_argument("--output",type=Path,help="new non-secret Windows commissioning draft (apply only)")
    args=parser.parse_args()
    try:
        if not sys.stdin.isatty() or not sys.stderr.isatty():
            raise RegistrationError("interactive_terminal_required")
        if args.output and (not args.apply or args.output.exists() or args.output.is_symlink()
                            or not args.output.parent.is_dir()):
            raise RegistrationError("output_requires_apply_and_unused_path")
        vault=Vault()
        payload=vault.load(args.profile,getpass("Profile passphrase: "))
        with vault.materialize(payload) as raw:
            manifest=validate_manifest(read_manifest(args.manifest),raw["project_ref"])
            print(json.dumps({"project_ref":manifest["project_ref"],"tenant_id":manifest["tenant_id"],
                "factory_id":manifest["factory_id"],"gateway_id":manifest["gateway_id"],
                "origin":manifest["backend_url"],"manifest_sha256":digest(manifest)},sort_keys=True))
            phrase=f"{'REGISTER' if args.apply else 'PLAN REGISTER'} {manifest['project_ref']} {manifest['gateway_id']} {digest(manifest)}"
            confirmation=input(f"Type {phrase}: ")
            admin=getpass("Temporary candidate postgres URL (not saved): ")
            token=getpass("Random Gateway token (not saved): ") if args.apply else None
            if args.apply and not hmac.compare_digest(token,getpass("Repeat Gateway token: ")):
                raise RegistrationError("gateway_token_confirmation_mismatch")
            result=setup(raw,manifest,admin,confirmation,apply=args.apply,token=token)
            if result["ok"] and args.apply and args.output:
                try:
                    export_draft(args.output,manifest)
                    result["draft_exported"]=True
                except Exception:
                    result.update(ok=False,stage="export",error="registration_verified_but_draft_export_failed")
    except (Exception,KeyboardInterrupt):
        result={"ok":False,"error":"profile_or_input_failed"}
    print(json.dumps(result,sort_keys=True))
    return 0 if result["ok"] else 1


if __name__=="__main__":
    raise SystemExit(main())
