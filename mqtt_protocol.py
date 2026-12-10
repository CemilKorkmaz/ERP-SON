"""Versioned, identity-scoped MQTT telemetry and database-commit ACK wire protocol."""
from __future__ import annotations

import hashlib
import hmac
import json
import re
from datetime import datetime, timezone
from typing import Any
from uuid import UUID

PROTOCOL_VERSION = 1
_ID_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_.-]{0,99}$")
_ACK_FIELDS = ("schema_version", "message_id", "batch_id", "tenant_id", "factory_id",
               "gateway_id", "accepted", "duplicate", "database_commit", "committed_at")


def validate_identity(tenant_id: Any, factory_id: Any, gateway_id: Any) -> tuple[str, str, str]:
    values = (tenant_id, factory_id, gateway_id)
    if any(not isinstance(value, str) or not _ID_RE.fullmatch(value) for value in values):
        raise ValueError("invalid MQTT identity segment")
    return values  # type: ignore[return-value]


def topic_for(tenant_id: str, factory_id: str, gateway_id: str, kind: str) -> str:
    tenant, factory, gateway = validate_identity(tenant_id, factory_id, gateway_id)
    if kind not in {"telemetry", "ingestion-ack", "health"}:
        raise ValueError("unsupported MQTT topic kind")
    return f"v{PROTOCOL_VERSION}/{tenant}/{factory}/{gateway}/{kind}"


def parse_topic(topic: str, expected_kind: str) -> tuple[str, str, str]:
    if not isinstance(topic, str):
        raise ValueError("invalid MQTT topic")
    parts = topic.split("/")
    if len(parts) != 5 or parts[0] != f"v{PROTOCOL_VERSION}" or parts[4] != expected_kind:
        raise ValueError("invalid MQTT topic")
    return validate_identity(*parts[1:4])


def _uuid(value: Any, field: str) -> str:
    if not isinstance(value, str):
        raise ValueError(f"invalid {field}")
    try:
        return str(UUID(value))
    except (ValueError, TypeError, AttributeError) as exc:
        raise ValueError(f"invalid {field}") from exc


def telemetry_envelope(payload: dict[str, Any], batch_id: str) -> dict[str, Any]:
    message_id = _uuid(payload.get("message_id"), "message_id")
    batch_id = _uuid(batch_id, "batch_id")
    return {"schema_version": PROTOCOL_VERSION, "batch_id": batch_id,
            "message_id": message_id, "telemetry": payload}


def validate_telemetry_envelope(raw: Any) -> tuple[str, str, dict[str, Any]]:
    if not isinstance(raw, dict) or set(raw) != {"schema_version", "batch_id", "message_id", "telemetry"}:
        raise ValueError("invalid telemetry envelope schema")
    if type(raw.get("schema_version")) is not int or raw["schema_version"] != PROTOCOL_VERSION:
        raise ValueError("unsupported telemetry schema version")
    batch_id = _uuid(raw.get("batch_id"), "batch_id")
    message_id = _uuid(raw.get("message_id"), "message_id")
    telemetry = raw.get("telemetry")
    if not isinstance(telemetry, dict) or _uuid(telemetry.get("message_id"), "telemetry.message_id") != message_id:
        raise ValueError("telemetry message ID does not match envelope")
    return batch_id, message_id, telemetry


def _ack_canonical(body: dict[str, Any]) -> bytes:
    fields = {key: body.get(key) for key in _ACK_FIELDS}
    return json.dumps(fields, sort_keys=True, separators=(",", ":"), allow_nan=False).encode("utf-8")


def sign_application_ack(secret: str, body: dict[str, Any]) -> str:
    if not isinstance(secret, str) or len(secret) < 32:
        raise ValueError("MQTT application ACK secret must be at least 32 characters")
    return hmac.new(secret.encode("utf-8"), _ack_canonical(body), hashlib.sha256).hexdigest()


def make_application_ack(*, secret: str, identity: tuple[str, str, str], message_id: str,
                         batch_id: str, duplicate: bool) -> dict[str, Any]:
    tenant, factory, gateway = validate_identity(*identity)
    body = {"schema_version": PROTOCOL_VERSION, "message_id": _uuid(message_id, "message_id"),
        "batch_id": _uuid(batch_id, "batch_id"), "tenant_id": tenant, "factory_id": factory,
        "gateway_id": gateway, "accepted": True, "duplicate": bool(duplicate),
        "database_commit": "committed", "committed_at": datetime.now(timezone.utc).isoformat()}
    body["signature"] = sign_application_ack(secret, body)
    return body


def validate_application_ack(raw: Any, *, secret: str, identity: tuple[str, str, str],
                             message_id: str, batch_id: str) -> dict[str, Any]:
    tenant, factory, gateway = validate_identity(*identity)
    required = set(_ACK_FIELDS) | {"signature"}
    if not isinstance(raw, dict) or set(raw) != required:
        raise ValueError("invalid application ACK schema")
    if type(raw.get("schema_version")) is not int or raw["schema_version"] != PROTOCOL_VERSION:
        raise ValueError("unsupported application ACK version")
    if (raw.get("tenant_id"), raw.get("factory_id"), raw.get("gateway_id")) != (tenant, factory, gateway):
        raise ValueError("application ACK identity mismatch")
    if raw.get("message_id") != _uuid(message_id, "message_id") or raw.get("batch_id") != _uuid(batch_id, "batch_id"):
        raise ValueError("application ACK correlation mismatch")
    if raw.get("accepted") is not True or type(raw.get("duplicate")) is not bool:
        raise ValueError("application ACK is not accepted")
    if raw.get("database_commit") != "committed":
        raise ValueError("application ACK does not prove database commit")
    committed_at = raw.get("committed_at")
    if not isinstance(committed_at, str):
        raise ValueError("application ACK commit timestamp missing")
    try:
        stamp = datetime.fromisoformat(committed_at.replace("Z", "+00:00"))
    except ValueError as exc:
        raise ValueError("invalid application ACK commit timestamp") from exc
    if stamp.utcoffset() is None:
        raise ValueError("application ACK commit timestamp must be timezone-aware")
    signature = raw.get("signature")
    expected = sign_application_ack(secret, raw)
    if not isinstance(signature, str) or not hmac.compare_digest(signature, expected):
        raise ValueError("application ACK signature mismatch")
    return {"message_id": raw["message_id"], "batch_id": raw["batch_id"],
            "duplicate": raw["duplicate"], "committed_at": committed_at}
