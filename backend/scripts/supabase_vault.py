"""Operator-only encrypted candidate profile vault; never activates a deployment.

Each profile has its own random scrypt salt and AES-GCM nonce. No persistent
master key, password, plaintext DSN or plaintext temporary file is written.
"""
from __future__ import annotations

import base64
from contextlib import contextmanager
import json
import os
from pathlib import Path
import re
import stat
import sys
import tempfile

from cryptography.hazmat.primitives.ciphers.aead import AESGCM
from cryptography.hazmat.primitives.kdf.scrypt import Scrypt

from backend.scripts import supabase_candidate as candidate

MAGIC = b"FORGEOS-CANDIDATE-1\x00"
MAX_FILE = 2 * 1024 * 1024
MAX_CA = 256 * 1024
PROFILE_ID = re.compile(r"[a-z0-9][a-z0-9_-]{0,63}")
FIELDS = {"project_ref","url","publishable","secret","db_host","database_url","ca"}


class VaultError(ValueError):
    pass


def default_root():
    home=Path.home()
    if sys.platform=="win32":
        return Path(os.environ["LOCALAPPDATA"])/"ForgeOS"/"candidate-vault"
    if sys.platform=="darwin":
        return home/"Library"/"Application Support"/"ForgeOS"/"candidate-vault"
    return Path(os.environ.get("XDG_DATA_HOME",home/".local"/"share"))/"forgeos"/"candidate-vault"


def profile_id(value):
    if (not isinstance(value,str) or not PROFILE_ID.fullmatch(value)
            or value in {"con","prn","aux","nul",*(f"com{i}" for i in range(1,10)),*(f"lpt{i}" for i in range(1,10))}):
        raise VaultError("invalid_profile_name")
    return value


def key(password,salt):
    if not isinstance(password,str) or not 16<=len(password)<=256:
        raise VaultError("passphrase_length_16_to_256")
    return Scrypt(salt=salt,length=32,n=2**17,r=8,p=1).derive(password.encode("utf-8"))


def aad(name):
    return MAGIC+profile_id(name).encode("ascii")


def seal(name,password,payload):
    salt,nonce=os.urandom(16),os.urandom(12)
    plain=json.dumps(payload,ensure_ascii=True,separators=(",",":"),allow_nan=False).encode("utf-8")
    if len(plain)>MAX_FILE-128:
        raise VaultError("profile_too_large")
    return MAGIC+salt+nonce+AESGCM(key(password,salt)).encrypt(nonce,plain,aad(name))


def unseal(name,password,blob):
    if not isinstance(blob,bytes) or len(blob)>MAX_FILE or len(blob)<len(MAGIC)+44 or not blob.startswith(MAGIC):
        raise VaultError("invalid_or_unreadable_profile")
    i=len(MAGIC)
    try:
        plain=AESGCM(key(password,blob[i:i+16])).decrypt(blob[i+16:i+28],blob[i+28:],aad(name))
        payload=json.loads(plain)
        if not isinstance(payload,dict) or set(payload)!={"version","settings","ca_b64"} or payload["version"]!=1:
            raise ValueError()
        if not isinstance(payload["settings"],dict) or set(payload["settings"])!=FIELDS-{"ca"}:
            raise ValueError()
        if not all(isinstance(v,str) for v in payload["settings"].values()):
            raise ValueError()
        material=base64.b64decode(payload["ca_b64"],validate=True)
        if not 0<len(material)<=MAX_CA:
            raise ValueError()
        return payload
    except Exception:
        raise VaultError("invalid_passphrase_or_profile") from None


def reparse(info):
    return bool(getattr(info,"st_file_attributes",0)&getattr(stat,"FILE_ATTRIBUTE_REPARSE_POINT",0x400))


class Vault:
    def __init__(self,root=None):
        self.root=Path(root) if root is not None else default_root()
        if not self.root.is_absolute():
            raise VaultError("absolute_vault_directory_required")

    def ensure_root(self):
        # Walk from the filesystem root before creating anything; refuse redirects.
        for path in (*reversed(self.root.parents),self.root):
            try:
                info=path.lstat()
            except FileNotFoundError:
                path.mkdir(mode=0o700,exist_ok=True)
                info=path.lstat()
            if not stat.S_ISDIR(info.st_mode) or reparse(info):
                raise VaultError("unsafe_vault_directory")
        info=self.root.lstat()
        if os.name!="nt" and (info.st_uid!=os.getuid() or info.st_mode&0o077):
            raise VaultError("vault_requires_private_owner_directory")

    def path(self,name):
        return self.root/(profile_id(name)+".fov")

    def read_blob(self,name):
        self.ensure_root()
        path=self.path(name)
        try:
            info=path.lstat()
            if not stat.S_ISREG(info.st_mode) or reparse(info) or info.st_nlink!=1:
                raise VaultError("unsafe_profile_file")
            if os.name!="nt" and (info.st_uid!=os.getuid() or info.st_mode&0o077):
                raise VaultError("unsafe_profile_permissions")
            flags=os.O_RDONLY|getattr(os,"O_BINARY",0)|getattr(os,"O_NOFOLLOW",0)
            fd=os.open(path,flags)
            with os.fdopen(fd,"rb") as stream:
                current=os.fstat(stream.fileno())
                if (current.st_dev,current.st_ino)!=(info.st_dev,info.st_ino) or current.st_size>MAX_FILE:
                    raise VaultError("unsafe_profile_file")
                raw=stream.read(MAX_FILE+1)
            if len(raw)>MAX_FILE:
                raise VaultError("profile_too_large")
            return raw
        except VaultError:
            raise
        except OSError:
            raise VaultError("invalid_or_unreadable_profile") from None

    def names(self):
        self.ensure_root()
        return sorted(p.stem for p in self.root.glob("*.fov")
                      if PROFILE_ID.fullmatch(p.stem) and stat.S_ISREG(p.lstat().st_mode) and not reparse(p.lstat()))

    def save(self,name,password,raw):
        """Save only after fresh read-only API + DB checks. No overwrite or activation."""
        self.ensure_root()
        dest=self.path(name)
        if dest.exists() or dest.is_symlink():
            raise VaultError("profile_already_exists")
        # Validate password before making network requests.
        if not isinstance(password,str) or not 16<=len(password)<=256:
            raise VaultError("passphrase_length_16_to_256")
        try:
            config=candidate.validate(raw)
            with open(config.ca,"rb") as stream:
                ca=stream.read(MAX_CA+1)
            if not 0<len(ca)<=MAX_CA:
                raise VaultError("ca_size_invalid")
            # Store the exact CA tested, not a mutable external path.
            from sqlalchemy.engine import make_url
            dsn=make_url(config.database_url)
            settings={k:getattr(config,k) for k in FIELDS-{"ca"}}
            settings["database_url"]=dsn.difference_update_query(["sslrootcert"]).render_as_string(hide_password=False)
            payload={"version":1,"settings":settings,"ca_b64":base64.b64encode(ca).decode("ascii")}
            with self.materialize(payload) as verified:
                report=candidate.check(verified)
            if not (report.get("auth_settings_read") and report.get("asymmetric_jwks_present")
                    and report.get("admin_read_authorized") and report.get("tls_verify_full")
                    and report.get("restricted_runtime_role") and report.get("stage") in
                    {"complete","schema_preparation_required"}):
                return dict(report,credentials_saved=False)
            encrypted=seal(name,password,payload)
            # Atomic no-replace publication. Hard link from exclusive temp file
            # within the same directory; no plaintext is ever stored in it.
            fd,temp=tempfile.mkstemp(prefix=".candidate-",dir=self.root)
            try:
                with os.fdopen(fd,"wb") as stream:
                    stream.write(encrypted)
                    stream.flush()
                    os.fsync(stream.fileno())
                try:
                    os.link(temp,dest)
                except FileExistsError:
                    raise VaultError("profile_already_exists") from None
            finally:
                Path(temp).unlink(missing_ok=True)
            return dict(report,credentials_saved=True,active_configuration_changed=False)
        except VaultError:
            raise
        except candidate.InvalidCandidate as exc:
            return {"ok":False,"stage":"configuration","error":str(exc),
                    "credentials_saved":False,"active_configuration_changed":False,
                    "writes_performed":False,"migrations_run":False}
        except Exception:
            raise VaultError("candidate_save_failed") from None

    def load(self,name,password):
        return unseal(name,password,self.read_blob(name))

    @contextmanager
    def materialize(self,payload):
        """Only public CA certificate bytes go into a temporary file."""
        material=base64.b64decode(payload["ca_b64"],validate=True)
        if not 0<len(material)<=MAX_CA:
            raise VaultError("ca_size_invalid")
        with tempfile.TemporaryDirectory(prefix="forgeos-ca-") as directory:
            path=Path(directory)/"ca.pem"
            path.write_bytes(material)
            yield dict(payload["settings"],ca=str(path))

    def recheck(self,name,password):
        payload=self.load(name,password)
        with self.materialize(payload) as raw:
            return dict(candidate.check(raw),credentials_saved=True,active_configuration_changed=False)
