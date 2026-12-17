"""Public-only deployment artifact inventory and immutable release verification."""
from __future__ import annotations

import hashlib
import json
from pathlib import Path
import re
import stat

from backend.scripts import supabase_activate as activate, supabase_prepare as prepare
from backend.scripts.supabase_vault import profile_id

MAX_FILES=256
MAX_FILE=16*1024*1024
MAX_TOTAL=64*1024*1024
MAX_MANIFEST=128*1024
FIELDS={"version","profile","project_ref","origin","port","files","artifact_sha256"}
PATH_PATTERN=re.compile(r"[A-Za-z0-9][A-Za-z0-9_.-]*(?:/[A-Za-z0-9][A-Za-z0-9_.-]*)*")


class ReleaseError(ValueError):
    pass


def canonical(value):
    return json.dumps(value,sort_keys=True,separators=(",",":"),ensure_ascii=True).encode("ascii")


def artifact_digest(files):
    return hashlib.sha256(canonical(files)).hexdigest()


def regular(path):
    info=path.lstat()
    if not stat.S_ISREG(info.st_mode) or info.st_nlink!=1:
        raise ReleaseError("unsafe_release_file")
    return info


def inventory(dist):
    dist=Path(dist)
    if not stat.S_ISDIR(dist.lstat().st_mode):
        raise ReleaseError("unsafe_release_directory")
    files={}
    total=0
    for path in sorted(dist.rglob("*")):
        relative=path.relative_to(dist).as_posix()
        if not PATH_PATTERN.fullmatch(relative):
            raise ReleaseError("invalid_public_artifact_path")
        mode=path.lstat().st_mode
        if stat.S_ISDIR(mode):
            continue
        size=regular(path).st_size
        total+=size
        if size>MAX_FILE or total>MAX_TOTAL or len(files)>=MAX_FILES:
            raise ReleaseError("public_artifact_limit_exceeded")
        with path.open("rb") as stream:
            data=stream.read(MAX_FILE+1)
        if len(data)!=size:
            raise ReleaseError("public_artifact_changed_during_read")
        files[relative]={"bytes":size,"sha256":hashlib.sha256(data).hexdigest()}
    if not files.get("index.html",{}).get("bytes"):
        raise ReleaseError("public_index_required")
    return files


def metadata(profile,config,origin,port,dist):
    files=inventory(dist)
    return {"version":1,"profile":profile_id(profile),"project_ref":config.project_ref,
            "origin":activate.validate_origin(origin),"port":activate.validate_port(port),
            "files":files,"artifact_sha256":artifact_digest(files)}


def deployment_info(manifest):
    return {"project_ref":manifest["project_ref"],"artifact_sha256":manifest["artifact_sha256"]}


def _unique(items):
    result={}
    for key,value in items:
        if key in result:
            raise ReleaseError("duplicate_release_manifest_key")
        result[key]=value
    return result


def read_release(root):
    root=Path(root)
    if not root.is_absolute() or not stat.S_ISDIR(root.lstat().st_mode):
        raise ReleaseError("absolute_release_directory_required")
    if {p.name for p in root.iterdir()}!={"release.json","dist"}:
        raise ReleaseError("unexpected_release_directory_contents")
    path=root/"release.json"
    if regular(path).st_size>MAX_MANIFEST:
        raise ReleaseError("release_manifest_too_large")
    with path.open("rb") as stream:
        data=stream.read(MAX_MANIFEST+1)
    if len(data)>MAX_MANIFEST:
        raise ReleaseError("release_manifest_too_large")
    manifest=json.loads(data,object_pairs_hook=_unique)
    if (not isinstance(manifest,dict) or set(manifest)!=FIELDS
            or type(manifest["version"]) is not int or manifest["version"]!=1):
        raise ReleaseError("invalid_release_manifest")
    profile_id(manifest["profile"])
    ref=manifest["project_ref"]
    if not isinstance(ref,str) or not re.fullmatch(r"[a-z0-9]{20}",ref) or ref==prepare.PROTECTED_REF:
        raise ReleaseError("invalid_or_protected_release_project")
    if activate.validate_origin(manifest["origin"])!=manifest["origin"]:
        raise ReleaseError("canonical_release_origin_required")
    activate.validate_port(manifest["port"])
    files=inventory(root/"dist")
    # Canonical comparison also distinguishes true from integer 1.
    if canonical(files)!=canonical(manifest["files"]) or artifact_digest(files)!=manifest["artifact_sha256"]:
        raise ReleaseError("public_release_inventory_mismatch")
    return manifest


def require_root_owned(root):
    """Service uses a root-administered release, not a writable code/artifact tree."""
    root=Path(root)
    if not root.is_absolute():
        raise ReleaseError("absolute_release_directory_required")
    for path in (*reversed(root.parents),root,*root.rglob("*")):
        info=path.lstat()
        if (info.st_uid!=0 or info.st_mode&0o022 or
                not (stat.S_ISDIR(info.st_mode) or stat.S_ISREG(info.st_mode))):
            raise ReleaseError("release_must_be_root_owned_and_not_group_world_writable")
