"""Run every active tenant in parallel. Tenants are read from the registry on each run."""
from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field

from sqlalchemy import select
from sqlalchemy.engine import Engine

from .client import PmsClient
from .db import DATA_TABLES, tenants
from .errors import AuthError, EtlError
from .loader import TableResult, sync_table
from .secrets import SecretProvider


@dataclass
class TenantResult:
    tenant: str
    tables: list[TableResult] = field(default_factory=list)
    failed_tables: list[str] = field(default_factory=list)
    retries: int = 0
    token_refreshes: int = 0
    error: str | None = None

    @property
    def ok(self) -> bool:
        return self.error is None and not self.failed_tables

    @property
    def rows(self) -> int:
        return sum(t.rows for t in self.tables)


def run_tenant(engine: Engine, tenant: dict, secrets: SecretProvider, now: str, client_kwargs: dict | None = None) -> TenantResult:
    result = TenantResult(tenant["name"])
    client = None
    try:
        client = PmsClient(tenant["base_url"], tenant["client_id"], secrets.get(tenant["secret_ref"]), **(client_kwargs or {}))
        for table in DATA_TABLES:
            try:
                result.tables.append(sync_table(engine, client, tenant["name"], table, now))
            except AuthError:
                raise
            except EtlError as exc:  # one broken table must not block the others
                result.failed_tables.append(f"{table}: {exc}")
    except EtlError as exc:
        result.error = f"{type(exc).__name__}: {exc}"
    finally:
        if client is not None:
            result.retries = client.stats["retries"]
            result.token_refreshes = client.stats["token_refreshes"]
    return result


def run_all(
    engine: Engine, secrets: SecretProvider, *, now: str, workers: int = 4, client_kwargs: dict | None = None
) -> list[TenantResult]:
    with engine.connect() as conn:
        active = [dict(r) for r in conn.execute(select(tenants).where(tenants.c.active.is_(True)).order_by(tenants.c.name)).mappings()]

    def work(tenant: dict) -> TenantResult:
        try:
            return run_tenant(engine, tenant, secrets, now, client_kwargs)
        except Exception as exc:  # last line of defence: never lose the other tenants
            return TenantResult(tenant["name"], error=f"{type(exc).__name__}: {exc}")

    with ThreadPoolExecutor(max_workers=workers) as pool:
        return list(pool.map(work, active))
