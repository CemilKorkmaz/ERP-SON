"""Build a pilot-only delivery bundle from an exact GitHub Actions checkout.

The Windows workflow calls this only after all local Windows smoke jobs pass.
No secrets, generated DB/queue, profile files or live acceptance claims are
included. Source is the tracked Git tree, not the runner's mutable worktree.
"""
from __future__ import annotations

import argparse
import hashlib
import json
import os
from pathlib import Path, PurePosixPath
import re
import shutil
import subprocess
import tempfile
import zipfile

MAX_REPORT=128*1024
MAX_INSTALLER=256*1024*1024
REPORTS=("windows-smoke-report.json","windows-commissioning-report.json",
         "windows-gateway-auth-report.json","windows-production-runtime-report.json","windows-scm-report.json")
ROOT=Path(__file__).resolve().parents[1]
GUIDE="docs/PILOT_RELEASE_START_TR.md"
VERSION="1.0.0-pilot.5"
SOURCE="ERP-SON-source.zip"
INSTALLER="ForgeOS-Gateway-Setup.exe"
ALLOWED_ENV={".env.example",".env.cloud.example"}
FORBIDDEN_DIRS={".git","node_modules",".venv","__pycache__","gateway-data",".demo-data",".demo-venv",".demo-pids",".demo-logs","production-data","dist","build"}
FORBIDDEN_SUFFIXES={".pem",".key",".crt",".pfx",".p12",".fov",".cred",".db",".sqlite",".sqlite3",".exe",".zip",".dpapi"}


class PackageError(ValueError):
    pass


def git(root,*args):
    return subprocess.check_output(["git","-C",str(root),*args])


def hash_file(path):
    h=hashlib.sha256()
    with Path(path).open("rb") as stream:
        for chunk in iter(lambda:stream.read(1024*1024),b""):
            h.update(chunk)
    return h.hexdigest()


def safe_source_path(name):
    path=PurePosixPath(name)
    if (any(ord(c)<32 or ord(c)==127 or c in '<>"|?*' for c in name)
            or path.is_absolute() or str(path)!=name or any(p in ("",".","..") or "\\" in p or ":" in p for p in path.parts)
            or any(p.lower() in FORBIDDEN_DIRS for p in path.parts)
            or path.suffix.lower() in FORBIDDEN_SUFFIXES
            or any(p.lower().startswith(".env") for p in path.parts) and name not in ALLOWED_ENV
            or any(p.lower() in {"commissioning.json","gateway-token.dpapi","profile.fov","vault-passphrase.cred"} for p in path.parts)):
        raise PackageError("non_source_or_credential_path_in_git_tree")


def tracked_files(root,sha):
    result=set()
    normalized=set()
    for entry in git(root,"ls-tree","-r","-z",sha).split(b"\0"):
        if not entry:
            continue
        meta,raw=entry.split(b"\t",1)
        mode,kind,_=meta.decode("ascii").split()
        name=raw.decode("utf-8")
        safe_source_path(name)
        if mode not in ("100644","100755") or kind!="blob" or name.casefold() in normalized:
            raise PackageError("unsupported_git_tree_entry")
        normalized.add(name.casefold())
        result.add(name)
    if not {"README.md",GUIDE,"backend/requirements.txt","frontend/package-lock.json",
            "windows/installer/ForgeOS-Gateway.iss"}<=result:
        raise PackageError("incomplete_source_tree")
    return result


def make_source(root,sha,dest,files):
    git(root,"archive","--format=zip","--prefix=ERP-SON/","--output="+str(dest),sha)
    with zipfile.ZipFile(dest) as archive:
        names=archive.namelist()
        if len(names)!=len(set(names)) or any(not n.startswith("ERP-SON/") for n in names):
            raise PackageError("unexpected_archive_entries")
        if {n[len("ERP-SON/"):] for n in names if not n.endswith("/")}!=files:
            raise PackageError("source_archive_inventory_mismatch")
        if archive.testzip() is not None:
            raise PackageError("source_archive_corrupt")


def report(path):
    with path.open("rb") as stream:
        data=stream.read(MAX_REPORT+1)
    if len(data)>MAX_REPORT:
        raise PackageError("smoke_report_too_large")
    result=json.loads(data)
    if not isinstance(result,dict) or result.get("passed") is not True:
        raise PackageError("smoke_evidence_not_passed")
    return result


def required_true(data,*keys):
    if not isinstance(data,dict) or any(data.get(k) is not True for k in keys):
        raise PackageError("required_smoke_evidence_missing")


def matched_count(data,first,*rest):
    n=data.get(first)
    if type(n) is not int or n<1 or any(type(data.get(k)) is not int or data[k]!=n for k in rest):
        raise PackageError("offline_recovery_evidence_mismatch")
    return n


def summarize_evidence(root):
    demo,commission,auth,runtime,scm=(report(root/name) for name in REPORTS)
    required_true(demo,"frozen_self_test","settings_validation_and_port_roundtrip","running_settings_change_refused",
                  "nonempty_queue_endpoint_change_refused","graceful_shutdown")
    required_true(demo.get("gui"),"passed","graceful_stop","settings_invalid_rejected",
                  "settings_persisted","settings_disabled_while_running","worker_poll_interval_verified")
    demo_recovered=matched_count(demo,"offline_ids","offline_ids_persisted","receipt_ids")
    if demo.get("sqlite_integrity")!="ok" or demo.get("final_pending")!=0 or demo.get("error_queue")!=0 or demo.get("machine_snapshots")!=3:
        raise PackageError("demo_smoke_evidence_mismatch")
    required_true(commission,"no_ingestion_or_queue")
    required_true(commission.get("positive"),"opcua_sign_and_encrypt","server_certificate_pinned","https_readiness")
    required_true(auth,"http_contract_verified","no_ingestion_heartbeat_or_queue")
    required_true(runtime,"wrong_token_no_queue","initial_delivery","graceful_shutdown","changed_profile_refused",
                  "no_token_in_log","dpapi_cross_process_verified","supervisor_stored_token_delivery",
                  "supervisor_worker_restart","supervisor_graceful_stop","invalid_replacement_preserved",
                  "copied_profile_refused","corrupt_blob_refused","deleted_credential_refused")
    recovered=matched_count(runtime,"offline_ids","offline_receipts")
    if runtime.get("queue_integrity")!="ok" or runtime.get("final_pending")!=0:
        raise PackageError("production_queue_evidence_mismatch")
    credentialed=runtime.get("credentialed_scm")
    required_true(credentialed,"service_sid_acl_configured","service_account_dpapi_stored",
                  "interactive_account_decryption_refused","wrong_service_token_preserved",
                  "credentialed_scm_delivery","credentialed_scm_graceful_stop","service_credential_reused")
    if type(credentialed.get("credentialed_scm_start_count")) is not int or credentialed["credentialed_scm_start_count"]<2:
        raise PackageError("credentialed_service_restart_evidence_missing")
    installer=runtime.get("installer")
    required_true(installer,"passed","clean_install","uncommissioned_service_not_started",
                  "admin_profile_and_protected_material_saved","admin_token_provisioned","admin_invalid_token_preserved",
                  "installed_admin_gui_imported_draft_without_save","installed_admin_gui_loaded_profile",
                  "installed_service_delivery","admin_service_start","admin_service_stop",
                  "admin_service_restart_delivery","reinstall_preserved_profile_and_dpapi",
                  "reinstall_preserved_auto_start","uninstaller_child_completed",
                  "uninstalled_service_and_binaries","uninstall_retained_profile_and_queue")
    reinst=matched_count(installer,"reinstall_preserved_offline_ids","reinstall_recovered_receipts")
    required_true(scm,"scm_auto_start_configured","scm_running","failed_worker_retried",
                  "invalid_profile_no_queue","scm_stopped")
    # Explicit allowlist: never copy raw logs, reports, paths, tokens or PLC values.
    return {"windows_smokes_passed":True,"local_demo_recovered_messages":demo_recovered,
            "local_production_fixture_recovered_messages":recovered,
            "local_reinstall_fixture_recovered_messages":reinst,
            "secure_commissioning_verified":True,"gateway_auth_verified":True,
            "installed_profile_import_verified":True,"local_scm_recovery_verified":True,
            "installer_lifecycle_verified":True,"live_customer_or_physical_plc_verified":False}


def verify_bundle(root,manifest):
    expected={SOURCE,INSTALLER,"START_HERE_TR.md","RELEASE_MANIFEST.json","SHA256SUMS.txt"}
    if {p.name for p in root.iterdir()}!=expected:
        raise PackageError("unexpected_delivery_contents")
    for name,entry in manifest["files"].items():
        path=root/name
        if path.stat().st_size!=entry["bytes"] or hash_file(path)!=entry["sha256"]:
            raise PackageError("delivery_file_digest_mismatch")
    expected_sums="".join(f"{hash_file(root/name)}  {name}\n" for name in sorted(expected-{"SHA256SUMS.txt"}))
    if (root/"SHA256SUMS.txt").read_text(encoding="ascii")!=expected_sums:
        raise PackageError("delivery_checksum_manifest_mismatch")


def package(root,dest,env):
    root,dest=Path(root),Path(dest)
    sha=git(root,"rev-parse","HEAD").decode("ascii").strip()
    if not re.fullmatch(r"[0-9a-f]{40}",sha) or sha!=env.get("GITHUB_SHA"):
        raise PackageError("checkout_does_not_match_workflow_sha")
    run_id=env.get("GITHUB_RUN_ID","")
    attempt=env.get("GITHUB_RUN_ATTEMPT","")
    if not re.fullmatch(r"[1-9][0-9]{0,19}",run_id) or not re.fullmatch(r"[1-9][0-9]{0,5}",attempt):
        raise PackageError("github_run_identity_required")
    event=env.get("GITHUB_EVENT_NAME")
    main=env.get("GITHUB_REF")=="refs/heads/main" and event in ("push","workflow_dispatch")
    if not main and event!="pull_request":
        raise PackageError("release_requires_main_or_pr_preview")
    if dest.exists() or dest.is_symlink() or not dest.parent.is_dir():
        raise PackageError("unused_output_directory_required")
    evidence=summarize_evidence(root)
    files=tracked_files(root,sha)
    exe=root/"dist"/"installer"/INSTALLER
    if exe.is_symlink() or not exe.is_file() or not 2<=exe.stat().st_size<=MAX_INSTALLER:
        raise PackageError("installer_missing_or_invalid")
    with exe.open("rb") as stream:
        if stream.read(2)!=b"MZ":
            raise PackageError("installer_not_windows_executable")
    dest.mkdir()
    try:
        shutil.copyfile(exe,dest/INSTALLER)
        make_source(root,sha,dest/SOURCE,files)
        (dest/"START_HERE_TR.md").write_bytes(git(root,"show",sha+":"+GUIDE))
        records={name:{"bytes":(dest/name).stat().st_size,"sha256":hash_file(dest/name)}
                 for name in (SOURCE,INSTALLER,"START_HERE_TR.md")}
        result={"version":VERSION,"status":"pilot_candidate" if main else "pr_preview_not_for_site",
                "source_commit":sha,"github_run_id":int(run_id),"github_run_attempt":int(attempt),
                "windows_evidence":evidence,"files":records,
                "backend_ci_must_be_verified_for_same_commit":True,
                "production_accepted":False,"authenticode_signed_by_release_workflow":False}
        (dest/"RELEASE_MANIFEST.json").write_text(json.dumps(result,sort_keys=True,indent=2)+"\n",encoding="utf-8")
        names=sorted([*records,"RELEASE_MANIFEST.json"])
        (dest/"SHA256SUMS.txt").write_bytes("".join(f"{hash_file(dest/name)}  {name}\n" for name in names).encode("ascii"))
        verify_bundle(dest,result)
        return result
    except BaseException:
        shutil.rmtree(dest)
        raise


def main():
    parser=argparse.ArgumentParser()
    parser.add_argument("--output",type=Path,default=ROOT/"dist"/"pilot-release")
    args=parser.parse_args()
    try:
        result=package(ROOT,args.output.absolute(),os.environ)
        print(json.dumps({k:result[k] for k in ("version","status","source_commit","github_run_id")},sort_keys=True))
        return 0
    except Exception:
        # Raw subprocess output, report contents and absolute paths are not emitted.
        print("pilot_release_packaging_failed")
        return 1


if __name__=="__main__":
    raise SystemExit(main())
