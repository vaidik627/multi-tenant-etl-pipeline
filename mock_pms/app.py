"""Mock practice-management API with synthetic data, used to test the ETL pipeline.

Behaviour that mirrors real multi-tenant APIs:

* OAuth-style client-credentials login; tokens expire after N requests
* paginated tables filtered by ``updated_since``
* random 503s (flaky_rate)
* an /admin/mutate endpoint that updates and adds rows, so incremental loads can be tested
"""
from __future__ import annotations

import os
import random
import secrets as pysecrets
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone

from fastapi import FastAPI, Form, Header, HTTPException, Query

TS = "%Y-%m-%dT%H:%M:%SZ"
FIRST = ["Aisha", "Ben", "Chloe", "Dev", "Ella", "Farid", "Grace", "Hugo", "Isla", "Jack"]
LAST = ["Patel", "Smith", "Khan", "Jones", "Brown", "Taylor", "Evans", "Wilson", "Singh", "Clark"]


def default_tenants(count: int = 3) -> dict[str, dict]:
    return {
        f"demo-{chr(97 + i)}": {"client_id": f"demo-{chr(97 + i)}-client", "client_secret": f"secret-{i}"}
        for i in range(count)
    }


@dataclass
class PmsConfig:
    tenants: dict[str, dict] = field(default_factory=default_tenants)
    patients: int = 40
    appointments: int = 120
    invoices: int = 90
    flaky_rate: float = 0.0
    token_max_requests: int = 30
    now: str = ""
    seed: int = 11

    def __post_init__(self) -> None:
        if not self.now:
            self.now = datetime.now(timezone.utc).strftime(TS)


def config_from_env() -> PmsConfig:
    return PmsConfig(
        tenants=default_tenants(int(os.getenv("MOCK_TENANTS", "3"))),
        flaky_rate=float(os.getenv("FLAKY_RATE", "0.1")),
        token_max_requests=int(os.getenv("TOKEN_MAX_REQUESTS", "15")),
        seed=int(os.getenv("MOCK_SEED", "11")),
    )


def _ts(moment: datetime) -> str:
    return moment.strftime(TS)


def build_rows(tenant: str, cfg: PmsConfig) -> dict[str, list[dict]]:
    """Deterministic synthetic data. Row ages span ~30 months so the 24-month window matters."""
    rng = random.Random(f"{cfg.seed}:{tenant}")
    now = datetime.strptime(cfg.now, TS).replace(tzinfo=timezone.utc)

    def stamp() -> str:
        return _ts(now - timedelta(days=rng.randint(0, 900), seconds=rng.randint(0, 86399)))

    patients = [
        {"id": f"P{i:04d}", "full_name": f"{rng.choice(FIRST)} {rng.choice(LAST)}",
         "dob": f"{rng.randint(1950, 2015)}-{rng.randint(1, 12):02d}-{rng.randint(1, 28):02d}", "updated_at": stamp()}
        for i in range(1, cfg.patients + 1)
    ]
    appointments = [
        {"id": f"A{i:05d}", "patient_id": f"P{rng.randint(1, cfg.patients):04d}",
         "status": rng.choice(["booked", "attended", "cancelled"]), "starts_at": stamp(), "updated_at": stamp()}
        for i in range(1, cfg.appointments + 1)
    ]
    invoices = [
        {"id": f"I{i:05d}", "patient_id": f"P{rng.randint(1, cfg.patients):04d}",
         "amount": round(rng.uniform(20, 400), 2), "currency": "GBP", "issued_at": stamp(), "updated_at": stamp()}
        for i in range(1, cfg.invoices + 1)
    ]
    return {"patients": patients, "appointments": appointments, "invoices": invoices}


def create_app(cfg: PmsConfig | None = None) -> FastAPI:
    cfg = cfg or config_from_env()
    app = FastAPI(title="Mock PMS API")
    rng = random.Random(cfg.seed)
    data = {tenant: build_rows(tenant, cfg) for tenant in cfg.tenants}
    tokens: dict[str, dict] = {}
    clock = {"now": datetime.strptime(cfg.now, TS).replace(tzinfo=timezone.utc)}
    stats = {"token_requests": 0, "data_requests": 0, "rows_served": 0, "injected_503": 0, "expired_tokens": 0}
    app.state.data = data
    app.state.stats = stats
    app.state.cfg = cfg

    @app.get("/health")
    def health() -> dict:
        return {"ok": True}

    @app.post("/oauth/token")
    def token(client_id: str = Form(...), client_secret: str = Form(...)) -> dict:
        stats["token_requests"] += 1
        for tenant, creds in cfg.tenants.items():
            if creds["client_id"] == client_id and pysecrets.compare_digest(creds["client_secret"], client_secret):
                value = pysecrets.token_hex(16)
                tokens[value] = {"tenant": tenant, "requests": 0}
                return {"access_token": value, "token_type": "bearer"}
        raise HTTPException(401, "invalid_client")

    @app.get("/v1/{tenant}/{table}")
    def rows(
        tenant: str,
        table: str,
        updated_since: str | None = None,
        page: int = Query(1, ge=1),
        limit: int = Query(50, ge=1, le=200),
        authorization: str | None = Header(default=None),
    ) -> dict:
        bearer = (authorization or "").removeprefix("Bearer ").strip()
        session = tokens.get(bearer)
        if session is None:
            raise HTTPException(401, "invalid_token")
        session["requests"] += 1
        if session["requests"] > cfg.token_max_requests:
            tokens.pop(bearer, None)
            stats["expired_tokens"] += 1
            raise HTTPException(401, "token_expired")
        if session["tenant"] != tenant:
            raise HTTPException(403, "wrong_tenant")
        if rng.random() < cfg.flaky_rate:
            stats["injected_503"] += 1
            raise HTTPException(503, "temporarily_unavailable")
        if table not in data[tenant]:
            raise HTTPException(404, "unknown_table")
        stats["data_requests"] += 1
        matching = [r for r in data[tenant][table] if updated_since is None or r["updated_at"] >= updated_since]
        matching.sort(key=lambda r: (r["updated_at"], r["id"]))
        start = (page - 1) * limit
        chunk = matching[start : start + limit]
        stats["rows_served"] += len(chunk)
        return {"data": chunk, "page": page, "has_more": start + limit < len(matching)}

    @app.post("/admin/mutate")
    def mutate(tenant: str, count: int = 5, added: int = 3) -> dict:
        """Simulate a day of activity: update some rows and add new appointments."""
        clock["now"] += timedelta(hours=1)
        now = _ts(clock["now"])
        pool = data[tenant]["appointments"] + data[tenant]["invoices"]
        for row in rng.sample(pool, min(count, len(pool))):
            row["updated_at"] = now
            if "status" in row:
                row["status"] = "attended" if row["status"] != "attended" else "cancelled"
            else:
                row["amount"] = round(row["amount"] + 1.0, 2)
        base = len(data[tenant]["appointments"])
        for i in range(1, added + 1):
            data[tenant]["appointments"].append(
                {"id": f"A{base + i:05d}", "patient_id": "P0001", "status": "booked", "starts_at": now, "updated_at": now}
            )
        return {"mutated": count, "added": added, "now": now}

    return app


app = create_app()
