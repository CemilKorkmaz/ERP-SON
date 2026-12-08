"""Read-only, numeric-only connection budget checks for the protected cloud CI role."""
from __future__ import annotations

import re

from .runtime_connection_registry import application_name_matches


class ConnectionBudgetError(ValueError):
    pass


API_APPLICATION_NAME = re.compile(r"^erp-son-ci-api-[0-9a-f]{12}$")
OPCUA_APPLICATION_NAME = re.compile(r"^erp-son-ci-opcua-[0-9a-f]{12}$")


def _bounded_int(name: str, value: int, *, minimum: int, maximum: int) -> int:
    if isinstance(value, bool) or not isinstance(value, int) or not minimum <= value <= maximum:
        raise ConnectionBudgetError(f"{name} is outside its permitted numeric range")
    return value


def _safe_state(value: str | None) -> str:
    return value if value in {"active", "idle", "idle in transaction", "fastpath function call", "disabled"} else "other"


def attribute_runtime_sessions(rows: list[tuple[int, str | None, str | None]], *,
        api_application_name: str, api_pool_budget: int,
        additional_application_name: str, additional_pool_budget: int,
        api_backend_pids: set[int] | None = None,
        additional_backend_pids: set[int] | None = None) -> dict:
    """Attribute exact per-run application labels only when live pool registry PIDs match.

    Every unlabelled, stale, or unregistered connection remains external budget. Idle
    Supavisor sessions are not dropped from the count merely because they are idle.
    """
    if not API_APPLICATION_NAME.fullmatch(api_application_name or ""):
        api_application_name = ""
    if not OPCUA_APPLICATION_NAME.fullmatch(additional_application_name or ""):
        additional_application_name = ""
    api_cap = _bounded_int("api_pool_budget", api_pool_budget, minimum=0, maximum=2048)
    additional_cap = _bounded_int("additional_pool_budget", additional_pool_budget, minimum=0, maximum=256)

    api_backend_pids = api_backend_pids or set()
    additional_backend_pids = additional_backend_pids or set()
    counts = {"cloud_api": {}, "cloud_api_unverified": {}, "opcua_e2e": {},
        "opcua_e2e_unverified": {}, "cloud_preflight": {}, "unlabelled": {}, "other": {}}
    total = api_sessions = additional_sessions = api_labeled = additional_labeled = 0
    for backend_pid, application_name, state in rows:
        pid = _bounded_int("backend_pid", backend_pid, minimum=1, maximum=2_147_483_647)
        total += 1
        if application_name_matches(application_name, api_application_name):
            api_labeled += 1
            if pid in api_backend_pids:
                label = "cloud_api"
                api_sessions += 1
            else:
                # Matching app_name alone is not enough: stale/retained connections
                # are external unless the live pool registry confirms this exact PID.
                label = "cloud_api_unverified"
        elif application_name_matches(application_name, additional_application_name):
            additional_labeled += 1
            if pid in additional_backend_pids:
                label = "opcua_e2e"
                additional_sessions += 1
            else:
                label = "opcua_e2e_unverified"
        elif application_name == "erp-son-cloud-preflight":
            label = "cloud_preflight"
        elif not application_name:
            label = "unlabelled"
        else:
            label = "other"
        state_key = _safe_state(state)
        state_counts = counts[label]
        state_counts[state_key] = state_counts.get(state_key, 0) + 1

    api_included = min(api_sessions, api_cap)
    additional_included = min(additional_sessions, additional_cap)
    return {
        "observed_other_runtime_connections": total,
        "api_labeled_runtime_connections": api_labeled,
        "api_owned_runtime_connections": api_sessions,
        "api_connections_included_in_pool_budget": api_included,
        "unverified_api_label_connections": api_labeled - api_sessions,
        "additional_runtime_labeled_connections": additional_labeled,
        "additional_runtime_owned_connections": additional_sessions,
        "additional_connections_in_pool_budget": additional_included,
        "unverified_additional_runtime_connections": additional_labeled - additional_sessions,
        "other_concurrent_runtime_connections": total - api_included - additional_included,
        "runtime_sessions_by_process_label": counts,
    }


def calculate_connection_budget(*, role_connection_limit: int, pool_size: int,
        max_overflow: int, api_process_count: int, reserved_connections: int,
        other_runtime_pool_budget: int = 0, other_runtime_connections: int = 0) -> dict[str, int | bool]:
    """Calculate worst-case simultaneous role sessions from finite per-process pools."""
    role_limit = _bounded_int("role_connection_limit", role_connection_limit, minimum=1, maximum=100_000)
    size = _bounded_int("pool_size", pool_size, minimum=1, maximum=64)
    overflow = _bounded_int("max_overflow", max_overflow, minimum=0, maximum=64)
    processes = _bounded_int("api_process_count", api_process_count, minimum=1, maximum=32)
    reserve = _bounded_int("reserved_connections", reserved_connections, minimum=0, maximum=64)
    extra_pool = _bounded_int("other_runtime_pool_budget", other_runtime_pool_budget, minimum=0, maximum=256)
    other = _bounded_int("other_runtime_connections", other_runtime_connections, minimum=0, maximum=100_000)
    api_budget = processes * (size + overflow)
    planned = api_budget + extra_pool + other + reserve
    return {
        "runtime_role_connection_limit": role_limit,
        "configured_pool_size": size,
        "configured_max_overflow": overflow,
        "api_process_count": processes,
        "api_pool_connection_budget": api_budget,
        "other_runtime_pool_budget": extra_pool,
        "other_concurrent_runtime_connections": other,
        "reserved_connection_budget": reserve,
        "planned_connection_budget": planned,
        "remaining_connection_budget": role_limit - planned,
        "within_role_limit": planned <= role_limit,
    }
