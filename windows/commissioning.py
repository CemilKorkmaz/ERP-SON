"""Read-only commissioning probe; deliberately cannot start production ingestion."""
from __future__ import annotations

import asyncio
import json
from pathlib import Path
import re
import ssl
from datetime import datetime, timezone
from urllib.parse import urlsplit

import certifi
import httpx
from asyncua import Client, ua
from asyncua.crypto.security_policies import SecurityPolicyBasic256Sha256
from cryptography import x509
from cryptography.hazmat.primitives import hashes

FIELDS = {"tenant_id", "factory_id", "gateway_id", "endpoint", "backend_url",
          "application_uri", "client_certificate", "client_private_key",
          "server_certificate", "https_ca_file", "poll_interval_seconds", "machines"}
TAGS = {"temperature_actual", "temperature_target", "burner_active", "gas_total_nm3",
        "energy_total_kwh", "machine_state", "alarm_active", "sensor_quality"}


def identity(value):
    if not isinstance(value, str) or not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_.-]{0,99}", value):
        raise ValueError("Invalid identity")
    return value


def certificate(path):
    data = Path(path).read_bytes()
    cert = x509.load_pem_x509_certificate(data) if data.startswith(b"-----BEGIN") else x509.load_der_x509_certificate(data)
    now = datetime.now(timezone.utc)
    if not cert.not_valid_before_utc <= now <= cert.not_valid_after_utc:
        raise ValueError("Certificate outside validity period")
    return cert


def validate(path):
    return validate_config(json.loads(Path(path).read_text(encoding="utf-8")))


def read_draft(path):
    with Path(path).open("rb") as stream:
        body=stream.read(262145)
    if len(body)>262144:
        raise ValueError("Draft too large")
    def unique(items):
        result={}
        for key,value in items:
            if key in result:
                raise ValueError("Duplicate draft key")
            result[key]=value
        return result
    return validate_config(json.loads(body,object_pairs_hook=unique),draft=True)


def validate_config(config, *, draft=False):
    """Drafts are non-secret UI imports, never eligible for ingestion or saving."""
    if not isinstance(config, dict) or set(config) != FIELDS:
        raise ValueError("Unexpected commissioning fields")
    for key in ("tenant_id", "factory_id", "gateway_id"):
        identity(config[key])
        if config[key].startswith("demo-"):
            raise ValueError("Demo identities are not commissioning identities")
    for key, scheme in (("endpoint", "opc.tcp"), ("backend_url", "https")):
        value = config[key]
        if not isinstance(value, str) or any(c.isspace() or c == "\\" for c in value):
            raise ValueError("Invalid endpoint")
        url = urlsplit(value)
        if (url.scheme != scheme or not url.hostname or url.username is not None
                or url.password is not None or url.query or url.fragment or url.port == 0
                or (key == "endpoint" and url.port is None)
                or (key == "backend_url" and url.path not in ("", "/"))):
            raise ValueError("Invalid secure endpoint")
    if (not isinstance(config["application_uri"], str) or not config["application_uri"].startswith("urn:")
            or not 5 <= len(config["application_uri"]) <= 500
            or any(c.isspace() or ord(c) < 32 for c in config["application_uri"])):
        raise ValueError("Expected client application URN")
    if draft:
        if any(config[key] != "" for key in ("client_certificate", "client_private_key", "server_certificate")) or config["https_ca_file"] is not None:
            raise ValueError("Draft must not include certificate paths")
    else:
        for key in ("client_certificate", "client_private_key", "server_certificate", "https_ca_file"):
            value = config[key]
            if key == "https_ca_file" and value is None:
                continue
            if not isinstance(value, str) or not Path(value).is_absolute() or not Path(value).is_file():
                raise ValueError("Certificate/key must be an existing absolute file path")
        client_cert = certificate(config["client_certificate"])
        certificate(config["server_certificate"])
        uris = client_cert.extensions.get_extension_for_class(x509.SubjectAlternativeName).value.get_values_for_type(
            x509.UniformResourceIdentifier)
        if config["application_uri"] not in uris:
            raise ValueError("Client certificate application URI mismatch")
    interval = config["poll_interval_seconds"]
    if type(interval) is not int or not 1 <= interval <= 60:
        raise ValueError("Invalid polling interval")
    machines = config["machines"]
    if not isinstance(machines, list) or not 1 <= len(machines) <= 32:
        raise ValueError("Invalid machine count")
    seen = set()
    for machine in machines:
        if not isinstance(machine, dict) or set(machine) != {"machine_id", "tags"}:
            raise ValueError("Invalid machine")
        mid = identity(machine["machine_id"])
        if mid in seen:
            raise ValueError("Duplicate machine")
        seen.add(mid)
        tags = machine["tags"]
        if not isinstance(tags, list) or not 1 <= len(tags) <= len(TAGS):
            raise ValueError("Invalid tags")
        names = set()
        for tag in tags:
            if not isinstance(tag, dict) or set(tag) != {"name", "node_id"}:
                raise ValueError("Invalid tag")
            if tag["name"] not in TAGS or tag["name"] in names:
                raise ValueError("Invalid/duplicate tag name")
            node = tag["node_id"]
            if not isinstance(node, str) or not 1 <= len(node) <= 512:
                raise ValueError("Invalid NodeId")
            ua.NodeId.from_string(node)
            names.add(tag["name"])
        if "temperature_actual" not in names:
            raise ValueError("Machine requires temperature_actual")
    return config


async def configure_secure_client(client, config):
    client.application_uri = config["application_uri"]
    pin = certificate(config["server_certificate"]).fingerprint(hashes.SHA256())

    async def check_peer(cert, application):
        # Pin the exact server leaf, never silently trust discovery.
        if cert.fingerprint(hashes.SHA256()) != pin:
            raise ua.UaStatusCodeError(ua.StatusCodes.BadCertificateUntrusted)
        now = datetime.now(timezone.utc)
        if not cert.not_valid_before_utc <= now <= cert.not_valid_after_utc:
            raise ua.UaStatusCodeError(ua.StatusCodes.BadCertificateTimeInvalid)

    client.certificate_validator = check_peer
    await client.set_security(SecurityPolicyBasic256Sha256,
                              config["client_certificate"], config["client_private_key"],
                              server_certificate=config["server_certificate"],
                              mode=ua.MessageSecurityMode.SignAndEncrypt)


async def probe_opcua(config):
    client = Client(url=config["endpoint"], timeout=5)
    await configure_secure_client(client, config)
    count = 0
    connected = False
    try:
        await client.connect()
        connected = True
        for machine in config["machines"]:
            for tag in machine["tags"]:
                value = await client.get_node(tag["node_id"]).read_data_value()
                if not value.StatusCode.is_good():
                    raise ValueError("Tag quality not good")
                count += 1
    finally:
        if connected:
            try:
                await asyncio.wait_for(client.disconnect(), timeout=5)
            except Exception:
                client.disconnect_socket()
        else:
            client.disconnect_socket()
    return count


def probe_https(config):
    # Explicit trust store, normal hostname verification, no proxy or redirect.
    context = ssl.create_default_context(cafile=config["https_ca_file"] or certifi.where())
    with httpx.Client(verify=context, trust_env=False, follow_redirects=False, timeout=5) as client:
        response = client.get(config["backend_url"].rstrip("/") + "/ready")
        response.raise_for_status()
        if response.json() != {"status": "ok", "database": "connected"}:
            raise ValueError("Unexpected readiness response")


def preflight(path):
    config = validate(path)
    tags = asyncio.run(asyncio.wait_for(probe_opcua(config), timeout=60))
    probe_https(config)
    return {"status": "passed", "mode": "read_only_commissioning",
            "opcua_sign_and_encrypt": True, "server_certificate_pinned": True,
            "tags_read": tags, "https_readiness": True,
            "gateway_auth_verified": False, "ingestion_started": False}



def verify_gateway(path, token):
    """Verify the configured principal via HTTPS, without a heartbeat or ingestion."""
    return verify_gateway_config(validate(path), token)


def verify_gateway_config(config, token):
    if (not isinstance(token, str) or not 1 <= len(token) <= 1024
            or not token.isascii() or any(not 33 <= ord(c) <= 126 for c in token)):
        raise ValueError("Invalid gateway credential")
    principal = {key: config[key] for key in ("tenant_id", "factory_id", "gateway_id")}
    context = ssl.create_default_context(cafile=config["https_ca_file"] or certifi.where())
    with httpx.Client(verify=context, trust_env=False, follow_redirects=False, timeout=5) as client:
        response = client.post(config["backend_url"].rstrip("/") + "/api/gateway/verify",
                               json=principal, headers={"X-Gateway-Token": token})
        response.raise_for_status()
        if response.json() != {"authorized": True, **principal}:
            raise ValueError("Unexpected gateway authorization response")
    return {"status": "passed", "gateway_auth_verified": True, "ingestion_started": False,
            "heartbeat_sent": False, **principal}
