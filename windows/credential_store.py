"""Windows current-user DPAPI credential storage; no plaintext fallback."""
from __future__ import annotations

import ctypes
from ctypes import wintypes
import hashlib
import os
from pathlib import Path
import tempfile

from windows.commissioning import validate, verify_gateway_config
from windows.production_runtime import fingerprint, bind_queue

MAX_BLOB = 65536


class Blob(ctypes.Structure):
    _fields_ = [("cbData", wintypes.DWORD), ("pbData", ctypes.POINTER(ctypes.c_ubyte))]


def _blob(data):
    buffer = (ctypes.c_ubyte * len(data)).from_buffer_copy(data)
    return Blob(len(data), ctypes.cast(buffer, ctypes.POINTER(ctypes.c_ubyte))), buffer


def _crypt(data, entropy, decrypt=False):
    if os.name != "nt":
        raise RuntimeError("Windows DPAPI is required")
    api = ctypes.WinDLL("crypt32", use_last_error=True)
    kernel = ctypes.WinDLL("kernel32", use_last_error=True)
    kernel.LocalFree.argtypes = [ctypes.c_void_p]
    kernel.LocalFree.restype = ctypes.c_void_p
    fn = api.CryptUnprotectData if decrypt else api.CryptProtectData
    fn.argtypes = [ctypes.POINTER(Blob), ctypes.c_void_p if decrypt else wintypes.LPCWSTR,
                   ctypes.POINTER(Blob), ctypes.c_void_p, ctypes.c_void_p,
                   wintypes.DWORD, ctypes.POINTER(Blob)]
    fn.restype = wintypes.BOOL
    source, source_buf = _blob(data)
    salt, salt_buf = _blob(entropy)
    out = Blob()
    try:
        # UI_FORBIDDEN only: never use LOCAL_MACHINE scope.
        if not fn(ctypes.byref(source), None, ctypes.byref(salt), None, None, 1, ctypes.byref(out)):
            raise OSError("DPAPI operation failed")
        if not 0 < out.cbData <= MAX_BLOB:
            raise ValueError("Invalid DPAPI output")
        return ctypes.string_at(out.pbData, out.cbData)
    finally:
        ctypes.memset(source_buf, 0, len(source_buf))
        ctypes.memset(salt_buf, 0, len(salt_buf))
        if out.pbData:
            ctypes.memset(out.pbData, 0, out.cbData)
            kernel.LocalFree(ctypes.cast(out.pbData, ctypes.c_void_p))


def _entropy(path, config):
    # DPAPI binds the account; extra entropy binds exact profile and directory.
    return hashlib.sha256(("ForgeOS.Gateway.v1|" + os.path.normcase(str(path.resolve()))
                           + "|" + fingerprint(config)).encode("utf-8")).digest()


def _valid_token(token):
    if (not isinstance(token, str) or not 1 <= len(token) <= 1024
            or not token.isascii() or any(not 33 <= ord(c) <= 126 for c in token)):
        raise ValueError("Invalid gateway credential")
    return token


def credential_file(path):
    folder = path.parent / "production-data"
    if folder.is_symlink() or folder.resolve().parent != path.parent.resolve():
        raise ValueError("Invalid production folder")
    file = folder / "gateway-token.dpapi"
    if file.is_symlink():
        raise ValueError("Invalid credential file")
    return file


def load_token(path, config):
    file = credential_file(path)
    with file.open("rb") as stream:
        data = stream.read(MAX_BLOB+1)
    if not 0 < len(data) <= MAX_BLOB:
        raise ValueError("Invalid encrypted credential")
    return _valid_token(_crypt(data, _entropy(path, config), decrypt=True).decode("ascii"))


def _check_binding(folder, config):
    marker = folder / "profile-binding.json"
    if marker.is_symlink() or marker.exists():
        bind_queue(folder, fingerprint(config))
    elif any((folder / name).exists() for name in ("gateway.sqlite3", "gateway.sqlite3-wal",
                                                    "gateway.sqlite3-shm", "shutdown.json")):
        raise ValueError("Unbound production data")


def manage(path, operation, queue_lock, token=None):
    if path.name != "commissioning.json":
        raise ValueError("Expected commissioning.json")
    file = credential_file(path)
    if operation == "status" and not file.exists():
        return {"status": "missing"}
    file.parent.mkdir(parents=True, exist_ok=True)
    with queue_lock(file.parent):
        file = credential_file(path)
        if operation == "delete":
            file.unlink(missing_ok=True)
            return {"status": "deleted"}
        config = validate(path)
        _check_binding(file.parent, config)
        if operation == "status":
            load_token(path, config)
            return {"status": "available", "scope": "current_user"}
        if operation != "store":
            raise ValueError("Invalid operation")
        token = _valid_token(token)
        before = fingerprint(config)
        verify_gateway_config(config, token)
        if before != fingerprint(config):
            raise ValueError("Trust material changed")
        encrypted = _crypt(token.encode("ascii"), _entropy(path, config))
        temp = None
        try:
            with tempfile.NamedTemporaryFile(dir=file.parent, prefix=".credential-", delete=False) as stream:
                temp = Path(stream.name)
                stream.write(encrypted)
                stream.flush()
                os.fsync(stream.fileno())
            os.replace(temp, file)
        finally:
            if temp is not None:
                temp.unlink(missing_ok=True)
        return {"status": "stored", "scope": "current_user"}



def verify_stored(path, queue_lock):
    file = credential_file(path)
    with queue_lock(file.parent):
        config = validate(path)
        _check_binding(file.parent, config)
        return verify_gateway_config(config, load_token(path, config))
