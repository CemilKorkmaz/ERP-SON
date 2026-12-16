"""Offline vault tests using synthetic credentials and mock preflight."""
import json
import os
from pathlib import Path

import pytest

from backend.scripts import supabase_vault as vault

REF="abcdefghijklmnopqrst"
PUBLIC="sb_publishable_synthetic_test_only"
SECRET="sb_secret_synthetic_test_only"
PASSWORD="synthetic-database-password"
PASSPHRASE="a long synthetic test passphrase"
OTHER="a different synthetic passphrase"
HOST=f"db.{REF}.supabase.co"
CA=b"-----BEGIN CERTIFICATE-----\nsynthetic-fixture\n-----END CERTIFICATE-----\n"


@pytest.fixture
def raw(tmp_path):
    ca=tmp_path/"ca.pem"
    ca.write_bytes(CA)
    return {"project_ref":REF,"url":f"https://{REF}.supabase.co","db_host":HOST,
            "publishable":PUBLIC,"secret":SECRET,"ca":str(ca),
            "database_url":f"postgresql+psycopg://erp_runtime:{PASSWORD}@{HOST}:5432/postgres?sslmode=verify-full"}


@pytest.fixture
def ready(monkeypatch):
    def check(settings):
        assert Path(settings["ca"]).read_bytes()==CA
        assert settings["secret"]==SECRET
        assert settings["publishable"]==PUBLIC
        assert PASSWORD in settings["database_url"]
        return {"ok":True,"stage":"complete","auth_settings_read":True,
            "asymmetric_jwks_present":True,"admin_read_authorized":True,
            "tls_verify_full":True,"restricted_runtime_role":True,
            "schema_checks_passed":True,"active_configuration_changed":False,
            "writes_performed":False,"migrations_run":False}
    monkeypatch.setattr(vault.candidate,"check",check)
    return check


@pytest.fixture
def store(tmp_path):
    return vault.Vault(tmp_path/"profiles")


def test_roundtrip_and_active_config_unchanged(store,raw,ready,monkeypatch):
    monkeypatch.setenv("SUPABASE_URL","https://active.example.invalid")
    monkeypatch.setenv("DATABASE_URL","active-db")
    before=dict(os.environ)
    result=store.save("factory-a",PASSPHRASE,raw)
    assert result["credentials_saved"] and not result["active_configuration_changed"]
    blob=store.path("factory-a").read_bytes()
    for value in (PUBLIC,SECRET,PASSWORD,PASSPHRASE,REF):
        assert value.encode() not in blob
    assert store.names()==["factory-a"]
    # Original CA can disappear; the tested copy is encrypted in the profile.
    Path(raw["ca"]).unlink()
    payload=store.load("factory-a",PASSPHRASE)
    assert payload["settings"]["project_ref"]==REF
    assert payload["settings"]["secret"]==SECRET
    assert store.recheck("factory-a",PASSPHRASE)["ok"]
    assert dict(os.environ)==before
    assert list(store.root.iterdir())==[store.path("factory-a")]


def test_wrong_password_tamper_and_profile_rename(store,raw,ready):
    store.save("factory-a",PASSPHRASE,raw)
    original=store.path("factory-a").read_bytes()
    with pytest.raises(vault.VaultError,match="invalid_passphrase_or_profile"):
        store.load("factory-a",OTHER)
    path=store.path("factory-a")
    path.write_bytes(original[:-1]+bytes([original[-1]^1]))
    with pytest.raises(vault.VaultError,match="invalid_passphrase_or_profile"):
        store.load("factory-a",PASSPHRASE)
    path.write_bytes(original)
    path.rename(store.path("factory-b"))
    with pytest.raises(vault.VaultError,match="invalid_passphrase_or_profile"):
        store.load("factory-b",PASSPHRASE)


def test_profiles_separate_and_never_overwrite(store,raw,ready):
    store.save("factory-a",PASSPHRASE,raw)
    before=store.path("factory-a").read_bytes()
    with pytest.raises(vault.VaultError,match="profile_already_exists"):
        store.save("factory-a",OTHER,raw)
    store.save("factory-b",OTHER,raw)
    assert store.path("factory-a").read_bytes()==before
    assert store.path("factory-b").read_bytes()!=before
    assert store.names()==["factory-a","factory-b"]
    assert store.load("factory-b",OTHER)["settings"]["secret"]==SECRET


def test_failed_preflight_does_not_save(store,raw,monkeypatch):
    monkeypatch.setattr(vault.candidate,"check",lambda _:{"ok":False,"stage":"supabase_api","error":"api_key_or_project_rejected"})
    assert not store.save("factory-a",PASSPHRASE,raw)["credentials_saved"]
    assert store.names()==[]


def test_schema_preparation_needed_can_be_saved_but_not_activated(store,raw,ready,monkeypatch):
    def check(settings):
        return dict(ready(settings),ok=False,stage="schema_preparation_required",schema_checks_passed=False)
    monkeypatch.setattr(vault.candidate,"check",check)
    result=store.save("new-factory",PASSPHRASE,raw)
    assert result["credentials_saved"] and not result["ok"] and not result["active_configuration_changed"]


@pytest.mark.parametrize("name",["../outside","/tmp/profile","Factory","a.b","con","nul","lpt1",""])
def test_invalid_names(store,name):
    with pytest.raises(vault.VaultError,match="invalid_profile_name"):
        store.path(name)


def test_short_password_no_network(store,raw,monkeypatch):
    monkeypatch.setattr(vault.candidate,"check",lambda _:pytest.fail("network should not be attempted"))
    with pytest.raises(vault.VaultError,match="passphrase_length"):
        store.save("factory-a","short",raw)


@pytest.mark.skipif(os.name=="nt",reason="POSIX ownership/permission check")
def test_reject_insecure_directory_and_symlinks(tmp_path):
    parent=tmp_path/"unsafe"
    parent.mkdir(mode=0o755)
    parent.chmod(0o755)
    with pytest.raises(vault.VaultError,match="private_owner_directory"):
        vault.Vault(parent).names()
    target=tmp_path/"target"
    target.mkdir(mode=0o700)
    alias=tmp_path/"alias"
    alias.symlink_to(target,target_is_directory=True)
    with pytest.raises(vault.VaultError,match="unsafe_vault_directory"):
        vault.Vault(alias/"new").names()
    assert not (target/"new").exists()


def test_invalid_or_oversize_blob(store):
    store.ensure_root()
    path=store.path("factory-a")
    path.write_bytes(b"not an encrypted profile")
    if os.name!="nt": path.chmod(0o600)
    with pytest.raises(vault.VaultError):
        store.load("factory-a",PASSPHRASE)
    path.write_bytes(b"x"*(vault.MAX_FILE+1))
    with pytest.raises(vault.VaultError):
        store.load("factory-a",PASSPHRASE)
