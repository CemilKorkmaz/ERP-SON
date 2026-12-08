"""Read-only, numeric-only connection budget checks for the protected cloud CI role."""
from __future__ import annotations


class ConnectionBudgetError(ValueError):
    pass


def _bounded_int(name: str, value: int, *, minimum: int, maximum: int) -> int:
    if isinstance(value, bool) or not isinstance(value, int) or not minimum <= value <= maximum:
        raise ConnectionBudgetError(f"{name} is outside its permitted numeric range")
    return value


def calculate_connection_budget(*, role_connection_limit: int, pool_size: int,
        max_overflow: int, api_process_count: int, reserved_connections: int,
        other_runtime_pool_budget: int = 0, other_runtime_connections: int = 0) -> dict[str, int | bool]:
    """Calculate worst-case simultaneous role sessions; never assumes pooler reuse beyond QueuePool."""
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
