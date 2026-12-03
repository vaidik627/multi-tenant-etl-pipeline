"""Checks to run before a scheduled job starts: fail early with a clear reason."""
from __future__ import annotations

from sqlalchemy import inspect, select, text
from sqlalchemy.engine import Engine

from .client import PmsClient
from .db import metadata, tenants
from .errors import EtlError
from .secrets import SecretProvider


def run_preflight(engine: Engine, secrets: SecretProvider, client_kwargs: dict | None = None) -> list[tuple[str, bool, str]]:
    checks: list[tuple[str, bool, str]] = []

    try:
        with engine.connect() as conn:
            conn.execute(text("SELECT 1"))
        checks.append(("database reachable", True, ""))
    except Exception as exc:
        return [("database reachable", False, str(exc))]

    missing = set(metadata.tables) - set(inspect(engine).get_table_names())
    checks.append(("schema present", not missing, f"missing: {sorted(missing)}" if missing else ""))
    if missing:
        return checks

    with engine.connect() as conn:
        active = [dict(r) for r in conn.execute(select(tenants).where(tenants.c.active.is_(True))).mappings()]
    checks.append(("active tenants registered", bool(active), f"{len(active)} active"))

    for tenant in active:
        try:
            PmsClient(tenant["base_url"], tenant["client_id"], secrets.get(tenant["secret_ref"]), **(client_kwargs or {})).authenticate()
            checks.append((f"tenant {tenant['name']}: can authenticate", True, ""))
        except EtlError as exc:
            checks.append((f"tenant {tenant['name']}: can authenticate", False, str(exc)))
    return checks


def is_ready(checks: list[tuple[str, bool, str]]) -> bool:
    return all(ok for _, ok, _ in checks)
