from __future__ import annotations

import argparse
import os
import sys
from datetime import datetime, timezone

from sqlalchemy import select

from .db import make_engine, metadata, tenants, upsert
from .notify import format_summary, send_email
from .preflight import is_ready, run_preflight
from .runner import run_all
from .secrets import EnvSecretProvider


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="etlpipe", description="Multi-tenant incremental ETL")
    parser.add_argument("--db", default=os.getenv("DATABASE_URL", "sqlite:///etl.db"))
    sub = parser.add_subparsers(dest="command", required=True)

    sub.add_parser("init-db")
    add = sub.add_parser("add-tenant")
    add.add_argument("name")
    add.add_argument("--base-url", required=True)
    add.add_argument("--client-id", required=True)
    add.add_argument("--secret-ref", required=True)
    demo = sub.add_parser("seed-demo", help="register the mock API's demo tenants")
    demo.add_argument("--base-url", default="http://127.0.0.1:8000")
    demo.add_argument("--tenants", type=int, default=3)
    sub.add_parser("list-tenants")
    sub.add_parser("preflight")
    run = sub.add_parser("run")
    run.add_argument("--workers", type=int, default=4)
    run.add_argument("--email-to", help="comma-separated; needs SMTP_HOST and SMTP_FROM")

    args = parser.parse_args(argv)
    engine = make_engine(args.db)
    secrets = EnvSecretProvider()

    if args.command == "init-db":
        metadata.create_all(engine)
        print("Schema ready")
        return 0

    if args.command in ("add-tenant", "seed-demo"):
        rows = (
            [{"name": args.name, "base_url": args.base_url, "client_id": args.client_id,
              "secret_ref": args.secret_ref, "active": True}]
            if args.command == "add-tenant"
            else [{"name": f"demo-{chr(97 + i)}", "base_url": args.base_url, "client_id": f"demo-{chr(97 + i)}-client",
                   "secret_ref": f"demo-{chr(97 + i)}", "active": True} for i in range(args.tenants)]
        )
        with engine.begin() as conn:
            upsert(conn, tenants, rows, ["name"])
        print(f"Registered {len(rows)} tenant(s)")
        return 0

    if args.command == "list-tenants":
        with engine.connect() as conn:
            for row in conn.execute(select(tenants.c.name, tenants.c.base_url, tenants.c.active)):
                print(f"{row.name:<14}{row.base_url:<30}{'active' if row.active else 'inactive'}")
        return 0

    if args.command == "preflight":
        checks = run_preflight(engine, secrets)
        for name, ok, detail in checks:
            print(f"[{'ok' if ok else 'FAIL'}] {name} {detail}")
        print("READY" if is_ready(checks) else "NOT READY")
        return 0 if is_ready(checks) else 1

    now = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    results = run_all(engine, secrets, now=now, workers=args.workers)
    summary = format_summary(results, now)
    print(summary)
    if args.email_to:
        send_email(summary, subject="ETL run summary", sender=os.environ["SMTP_FROM"],
                   to=args.email_to.split(","), host=os.environ["SMTP_HOST"],
                   username=os.getenv("SMTP_USER"), password=os.getenv("SMTP_PASSWORD"))
    return 0 if all(r.ok for r in results) else 1


if __name__ == "__main__":
    sys.exit(main())
