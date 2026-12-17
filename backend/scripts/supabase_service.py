"""Prepare once, supervise a customer deployment, and check public HTTPS.

No installation, systemctl call, admin database credential, demo fallback or
live data write. Service manager must be configured by the host administrator.
"""
from __future__ import annotations

import argparse
from getpass import getpass
import hashlib
import json
import os
from pathlib import Path
import shutil
import signal
import socket
import stat
import subprocess
import sys
import tempfile
import threading
import time
from urllib.parse import urlsplit

import httpx

from backend.scripts import candidate_release as release, supabase_activate as activate
from backend.scripts import supabase_candidate as candidate
from backend.scripts.supabase_vault import Vault, VaultError, unseal

# systemd limits total credential size. Refuse large blobs before building.
MAX_PROFILE=512*1024
MAX_PASSPHRASE=1024


class ServiceError(ValueError):
    pass


def prepare_bundle(profile,raw,origin,port,confirmation,dest,*,builder=None):
    cfg=candidate.validate(raw)
    activate.guard(cfg)
    origin=activate.validate_origin(origin)
    port=activate.validate_port(port)
    if confirmation!=f"PACKAGE {profile} {cfg.project_ref} {origin} {port}":
        raise ServiceError("explicit_package_confirmation_required")
    dest=Path(dest)
    if not dest.is_absolute() or dest.exists() or dest.is_symlink() or not dest.parent.is_dir():
        raise ServiceError("new_absolute_release_directory_required")
    activate.runtime_preflight(cfg)
    build=activate.build_frontend if builder is None else builder
    with tempfile.TemporaryDirectory(prefix="forgeos-service-build-") as work:
        dist=build(cfg,work)
        activate.verify_frontend(cfg,dist)
        manifest=release.metadata(profile,cfg,origin,port,dist)
        # Publish only after fresh build and preflight succeed. A crash before
        # manifest publication leaves an incomplete directory that cannot start.
        dest.mkdir(mode=0o700)
        try:
            shutil.copytree(dist,dest/"dist")
            with (dest/"release.json").open("x",encoding="utf-8") as stream:
                json.dump(manifest,stream,sort_keys=True,indent=2)
                stream.write("\n")
            if release.read_release(dest)!=manifest:
                raise ServiceError("release_copy_verification_failed")
        except BaseException:
            shutil.rmtree(dest)
            raise
    return manifest


def _private_credential(root,name,limit):
    path=root/name
    info=path.lstat()
    if (not stat.S_ISREG(info.st_mode) or info.st_uid not in (0,os.geteuid())
            or info.st_mode&0o077 or info.st_size>limit or info.st_nlink!=1):
        raise ServiceError("unsafe_service_credential")
    fd=os.open(path,os.O_RDONLY|os.O_NOFOLLOW)
    with os.fdopen(fd,"rb") as stream:
        current=os.fstat(stream.fileno())
        if (current.st_ino,current.st_dev)!=(info.st_ino,info.st_dev):
            raise ServiceError("service_credential_changed")
        raw=stream.read(limit+1)
    if not raw or len(raw)>limit:
        raise ServiceError("invalid_service_credential_size")
    return raw


def load_credentials(manifest,env):
    root=Path(env.get("CREDENTIALS_DIRECTORY",""))
    if not root.is_absolute():
        raise ServiceError("service_credential_directory_required")
    info=root.lstat()
    if not stat.S_ISDIR(info.st_mode) or info.st_uid not in (0,os.geteuid()) or info.st_mode&0o077:
        raise ServiceError("unsafe_service_credential_directory")
    blob=_private_credential(root,"profile.fov",MAX_PROFILE)
    password=_private_credential(root,"vault-passphrase",MAX_PASSPHRASE).decode("utf-8")
    # Passphrase is exact bytes from the service manager; never trim silently.
    payload=unseal(manifest["profile"],password,blob)
    if payload["settings"]["project_ref"]!=manifest["project_ref"]:
        raise ServiceError("service_profile_project_mismatch")
    return payload


def _json_response(client,path,expected,*,headers=None):
    with client.stream("GET",path,headers=headers) as response:
        if response.status_code!=200 or response.headers.get("Content-Encoding","identity").lower()!="identity":
            raise ServiceError("deployment_http_check_failed")
        body=bytearray()
        for chunk in response.iter_bytes():
            body.extend(chunk)
            if len(body)>16384:
                raise ServiceError("deployment_response_too_large")
        if json.loads(body)!=expected:
            raise ServiceError("deployment_binding_or_readiness_mismatch")


def check_status(client,manifest,*,headers=None):
    _json_response(client,"/ready",{"status":"ok","database":"connected"},headers=headers)
    _json_response(client,"/api/deployment/info",release.deployment_info(manifest),headers=headers)


def local_probe(manifest):
    # Match the public Host header without contacting DNS or a proxy.
    with httpx.Client(base_url=f"http://127.0.0.1:{manifest['port']}",timeout=5,
                      trust_env=False,follow_redirects=False) as client:
        check_status(client,manifest,headers={"Host":urlsplit(manifest["origin"]).hostname})


def public_check(root,*,client_factory=None):
    manifest=release.read_release(root)
    factory=httpx.Client if client_factory is None else client_factory
    # Only unauthenticated reads, explicit system CA validation, no redirects/proxies.
    with factory(base_url=manifest["origin"],timeout=10,verify=True,trust_env=False,
                 follow_redirects=False,headers={"Accept-Encoding":"identity"}) as client:
        check_status(client,manifest)
        for name,record in manifest["files"].items():
            # The manifest is tied to inventory()'s restricted relative names.
            path="/" if name=="index.html" else "/"+name
            with client.stream("GET",path) as response:
                if response.status_code!=200 or response.headers.get("Content-Encoding","identity").lower()!="identity":
                    raise ServiceError("public_asset_unavailable")
                size=0
                digest=hashlib.sha256()
                for chunk in response.iter_bytes():
                    size+=len(chunk)
                    if size>record["bytes"]:
                        raise ServiceError("public_asset_inventory_mismatch")
                    digest.update(chunk)
                if size!=record["bytes"] or digest.hexdigest()!=record["sha256"]:
                    raise ServiceError("public_asset_inventory_mismatch")
        # Verify docs are actually absent, not just unlinked from the frontend.
        for path in ("/docs","/openapi.json","/redoc"):
            with client.stream("GET",path) as response:
                if response.status_code!=404:
                    raise ServiceError("public_api_docs_not_disabled")
    return {"state":"public_https_verified",**release.deployment_info(manifest),
            "asset_count":len(manifest["files"]),"writes_performed":False,
            "authenticated_browser_or_factory_acceptance_performed":False}


def notify_service(address,message):
    if not address or not address.startswith(("/","@")):
        raise ServiceError("systemd_notification_socket_required")
    destination="\x00"+address[1:] if address.startswith("@") else address
    with socket.socket(socket.AF_UNIX,socket.SOCK_DGRAM) as sock:
        sock.settimeout(3)
        sock.connect(destination)
        sock.sendall(message.encode("ascii"))


def supervise(process,marker,manifest,stopping,notify,*,probe=local_probe,timeout=120):
    """Never report READY until our child started and its local binding responds."""
    announced=False
    try:
        deadline=time.monotonic()+timeout
        while not stopping.is_set():
            if process.poll() is not None:
                raise ServiceError("service_child_exited_before_readiness")
            if marker.is_file():
                # Marker is private, emitted only after Uvicorn has actually
                # bound its socket. Confirm actual readiness and release binding.
                probe(manifest)
                if process.poll() is not None:
                    raise ServiceError("service_child_exited_before_readiness")
                if stopping.is_set():
                    break
                notify("READY=1\nSTATUS=ERP candidate ready")
                announced=True
                break
            if time.monotonic()>=deadline:
                raise ServiceError("service_startup_deadline_exceeded")
            stopping.wait(.2)
        while announced and not stopping.is_set():
            if process.poll() is not None:
                # Even unexpected exit 0 must be retried by Restart=on-failure.
                raise ServiceError("service_child_exited")
            stopping.wait(.5)
        if stopping.is_set():
            notify("STOPPING=1\nSTATUS=Stopping ERP candidate")
            return 0
        raise ServiceError("service_not_ready")
    finally:
        activate._stop(process) # only our own child


def run_service(root,env,stopping):
    if sys.platform!="linux" or os.geteuid()==0:
        raise ServiceError("dedicated_unprivileged_linux_service_required")
    address=env.get("NOTIFY_SOCKET","")
    if not address.startswith(("/","@")):
        raise ServiceError("systemd_notification_socket_required")
    root=Path(root)
    release.require_root_owned(root)
    manifest=release.read_release(root)
    payload=load_credentials(manifest,env)
    if stopping.is_set():
        return 0
    with Vault().materialize(payload) as raw:
        cfg=candidate.validate(raw)
        activate.guard(cfg)
        if cfg.project_ref!=manifest["project_ref"]:
            raise ServiceError("service_profile_project_mismatch")
        activate.runtime_preflight(cfg)
        if stopping.is_set():
            return 0
        # No npm, dependency installation, credential export, or network build at
        # boot. Use a private copy of the root-owned verified public bundle.
        with tempfile.TemporaryDirectory(prefix="forgeos-service-") as work:
            work=Path(work)
            dist=work/"dist"
            shutil.copytree(root/"dist",dist)
            activate.verify_frontend(cfg,dist)
            if release.inventory(dist)!=manifest["files"]:
                raise ServiceError("service_artifact_copy_mismatch")
            marker=work/"started"
            child=activate.backend_env(cfg,origin=manifest["origin"],port=manifest["port"],dist=dist,ready_file=marker)
            child["ERPSON_CANDIDATE_ARTIFACT_SHA256"]=manifest["artifact_sha256"]
            if stopping.is_set():
                return 0
            process=subprocess.Popen([sys.executable,"-m","backend.scripts.candidate_server"],
                    cwd=activate.ROOT,env=child,stdout=subprocess.DEVNULL,stderr=subprocess.DEVNULL)
            return supervise(process,marker,manifest,stopping,lambda value:notify_service(address,value))


def main():
    parser=argparse.ArgumentParser(description="Package, run or read-only verify an isolated customer service")
    sub=parser.add_subparsers(dest="command",required=True)
    build=sub.add_parser("package")
    build.add_argument("profile")
    build.add_argument("release",type=Path)
    build.add_argument("--origin",required=True)
    build.add_argument("--port",type=int,default=8100)
    for command in ("run","check"):
        sub.add_parser(command).add_argument("release",type=Path)
    args=parser.parse_args()
    try:
        if args.command=="package":
            if not sys.stdin.isatty() or not sys.stderr.isatty():
                raise ServiceError("interactive_terminal_required")
            vault=Vault()
            blob=vault.read_blob(args.profile)
            if len(blob)>MAX_PROFILE:
                raise ServiceError("profile_exceeds_service_credential_limit")
            password=getpass("Profile passphrase: ")
            payload=unseal(args.profile,password,blob)
            with vault.materialize(payload) as raw:
                origin=activate.validate_origin(args.origin)
                port=activate.validate_port(args.port)
                phrase=f"PACKAGE {args.profile} {raw['project_ref']} {origin} {port}"
                confirmation=input(f"Type {phrase}: ")
                manifest=prepare_bundle(args.profile,raw,origin,port,confirmation,args.release.absolute())
            result={"state":"release_packaged",**release.deployment_info(manifest),"active_configuration_changed":False}
        elif args.command=="check":
            result=public_check(args.release.absolute())
        else:
            stopping=threading.Event()
            for sig in (signal.SIGTERM,signal.SIGINT):
                signal.signal(sig,lambda *_:stopping.set())
            status=run_service(args.release,os.environ,stopping)
            print(json.dumps({"state":"service_stopped","exit_code":status}),flush=True)
            return status
        print(json.dumps({"ok":True,**result},sort_keys=True))
        return 0
    except (ServiceError,release.ReleaseError,activate.ActivationError,candidate.InvalidCandidate,VaultError) as exc:
        print(json.dumps({"ok":False,"stage":args.command,"error":str(exc)}),file=sys.stderr,flush=True)
    except (Exception,KeyboardInterrupt):
        print(json.dumps({"ok":False,"stage":args.command,"error":"candidate_service_operation_failed"}),file=sys.stderr,flush=True)
    return 1


if __name__=="__main__":
    raise SystemExit(main())
