"""Schema and portable upsert (SQLite for local runs, PostgreSQL for production)."""
from __future__ import annotations

from sqlalchemy import Boolean, Column, Integer, MetaData, String, Table, Text, create_engine
from sqlalchemy.dialects import postgresql, sqlite
from sqlalchemy.engine import Engine

metadata = MetaData()

DATA_TABLES = ("patients", "appointments", "invoices")
# Large, fast-growing tables get a time window on the first (full) load.
WINDOWED = {"appointments", "invoices"}

# Registry: adding a row here onboards a tenant. No code change or redeploy is needed.
tenants = Table(
    "tenants", metadata,
    Column("name", String(64), primary_key=True),
    Column("base_url", String(255), nullable=False),
    Column("client_id", String(128), nullable=False),
    Column("secret_ref", String(128), nullable=False),  # name of the secret, never the secret itself
    Column("active", Boolean, nullable=False, default=True),
)

# One row per (tenant, table): where the last successful load stopped.
sync_state = Table(
    "sync_state", metadata,
    Column("tenant", String(64), primary_key=True),
    Column("table_name", String(64), primary_key=True),
    Column("watermark", String(32)),
    Column("rows_loaded", Integer, nullable=False, default=0),
    Column("mode", String(24)),
    Column("last_run_at", String(32)),
)

# Raw layer: rows stored as received (JSON payload) plus the keys needed to upsert.
raw = {
    name: Table(
        f"raw_{name}", metadata,
        Column("tenant", String(64), primary_key=True),
        Column("id", String(64), primary_key=True),
        Column("updated_at", String(32), nullable=False),
        Column("payload", Text, nullable=False),
        Column("loaded_at", String(32), nullable=False),
    )
    for name in DATA_TABLES
}


def make_engine(url: str) -> Engine:
    kwargs = {"connect_args": {"timeout": 30}} if url.startswith("sqlite") else {"pool_pre_ping": True}
    return create_engine(url, **kwargs)


def upsert(conn, table: Table, rows: list[dict], keys: list[str]) -> None:
    """INSERT ... ON CONFLICT DO UPDATE, so re-running a load never duplicates rows."""
    if not rows:
        return
    dialect = conn.dialect.name
    if dialect == "postgresql":
        insert = postgresql.insert
    elif dialect == "sqlite":
        insert = sqlite.insert
    else:
        raise NotImplementedError(f"upsert not implemented for {dialect}")
    stmt = insert(table).values(rows)
    update = {c.name: stmt.excluded[c.name] for c in table.columns if c.name not in keys}
    conn.execute(stmt.on_conflict_do_update(index_elements=keys, set_=update))
