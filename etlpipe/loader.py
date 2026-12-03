"""Load one table for one tenant: full (windowed) on first run, incremental after that."""
from __future__ import annotations

import json
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone

from sqlalchemy import select
from sqlalchemy.engine import Engine

from .client import PmsClient
from .db import WINDOWED, raw, sync_state, upsert

TS = "%Y-%m-%dT%H:%M:%SZ"


@dataclass
class TableResult:
    table: str
    mode: str
    rows: int = 0
    pages: int = 0


def window_start(now: str, months: int) -> str:
    moment = datetime.strptime(now, TS).replace(tzinfo=timezone.utc)
    return (moment - timedelta(days=30 * months)).strftime(TS)


def sync_table(
    engine: Engine, client: PmsClient, tenant: str, table: str, now: str, *, window_months: int = 24, page_size: int = 50
) -> TableResult:
    with engine.connect() as conn:
        watermark = conn.execute(
            select(sync_state.c.watermark).where(sync_state.c.tenant == tenant, sync_state.c.table_name == table)
        ).scalar()

    if watermark:
        since, mode = watermark, "incremental"  # >= watermark, so boundary rows are re-read (harmless: upsert)
    elif table in WINDOWED:
        since, mode = window_start(now, window_months), "full-window"
    else:
        since, mode = None, "full"

    result = TableResult(table, mode)
    newest = watermark or ""
    for page in client.iter_pages(tenant, table, since, page_size):
        rows = [
            {
                "tenant": tenant,
                "id": item["id"],
                "updated_at": item["updated_at"],
                "payload": json.dumps(item, sort_keys=True),
                "loaded_at": now,
            }
            for item in page
        ]
        with engine.begin() as conn:  # commit per page: a crash loses at most one page
            upsert(conn, raw[table], rows, ["tenant", "id"])
        newest = max(newest, max(item["updated_at"] for item in page))
        result.rows += len(page)
        result.pages += 1

    # The watermark moves only after every page succeeded.
    with engine.begin() as conn:
        upsert(
            conn,
            sync_state,
            [{
                "tenant": tenant,
                "table_name": table,
                "watermark": newest or None,
                "rows_loaded": result.rows,
                "mode": mode,
                "last_run_at": now,
            }],
            ["tenant", "table_name"],
        )
    return result
