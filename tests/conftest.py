import json
import os
import socket
import threading
import time
from contextlib import contextmanager

import pytest
import requests
import uvicorn
from sqlalchemy import select

from etlpipe.db import make_engine, metadata, raw, tenants, upsert
from mock_pms.app import PmsConfig, create_app, default_tenants

NOW = "2026-12-01T00:00:00Z"
FAST = {"max_attempts": 8, "backoff_base": 0.001, "backoff_cap": 0.01}


def _free_port() -> int:
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


@contextmanager
def run_pms(cfg: PmsConfig):
    app = create_app(cfg)
    port = _free_port()
    server = uvicorn.Server(uvicorn.Config(app, host="127.0.0.1", port=port, log_level="error"))
    thread = threading.Thread(target=server.run, daemon=True)
    thread.start()
    deadline = time.time() + 10
    while not server.started:
        if time.time() > deadline:
            raise RuntimeError("mock API did not start")
        time.sleep(0.02)
    try:
        yield app, f"http://127.0.0.1:{port}"
    finally:
        server.should_exit = True
        thread.join(timeout=5)


@pytest.fixture
def pms():
    return run_pms


@pytest.fixture
def engine(tmp_path):
    """SQLite by default; set TEST_DATABASE_URL to run the same tests against PostgreSQL."""
    url = os.getenv("TEST_DATABASE_URL", f"sqlite:///{tmp_path / 'etl.db'}")
    engine = make_engine(url)
    metadata.drop_all(engine)
    metadata.create_all(engine)
    yield engine
    metadata.drop_all(engine)
    engine.dispose()


def register(engine, base_url, tenant_cfg: dict[str, dict]) -> dict[str, str]:
    """Add tenants to the registry and return the matching secrets."""
    rows, secrets = [], {}
    for name, creds in tenant_cfg.items():
        rows.append({"name": name, "base_url": base_url, "client_id": creds["client_id"],
                     "secret_ref": name, "active": True})
        secrets[name] = creds["client_secret"]
    with engine.begin() as conn:
        upsert(conn, tenants, rows, ["name"])
    return secrets


def db_rows(engine, tenant: str, table: str) -> dict[str, dict]:
    with engine.connect() as conn:
        found = conn.execute(select(raw[table].c.id, raw[table].c.payload).where(raw[table].c.tenant == tenant))
        return {row.id: json.loads(row.payload) for row in found}


def source_rows(app, tenant: str, table: str, since: str | None) -> dict[str, dict]:
    return {r["id"]: r for r in app.state.data[tenant][table] if since is None or r["updated_at"] >= since}


def mutate(base_url: str, tenant: str, **params) -> dict:
    return requests.post(f"{base_url}/admin/mutate", params={"tenant": tenant, **params}, timeout=5).json()
