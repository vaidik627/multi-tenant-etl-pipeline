"""One summary message per run, not one per tenant."""
from __future__ import annotations

import smtplib
from email.message import EmailMessage

from .runner import TenantResult


def format_summary(results: list[TenantResult], now: str) -> str:
    lines = [
        f"ETL run {now}",
        f"{'tenant':<12}{'rows':>8}{'retry':>7}{'tokens':>8}  status",
    ]
    for r in results:
        status = "OK" if r.ok else (r.error or "; ".join(r.failed_tables))
        lines.append(f"{r.tenant:<12}{r.rows:>8}{r.retries:>7}{r.token_refreshes:>8}  {status}")
    failed = sum(not r.ok for r in results)
    lines.append(f"{len(results) - failed}/{len(results)} tenants succeeded")
    return "\n".join(lines)


def send_email(body: str, *, subject: str, sender: str, to: list[str], host: str, port: int = 587,
               username: str | None = None, password: str | None = None) -> None:
    message = EmailMessage()
    message["Subject"], message["From"], message["To"] = subject, sender, ", ".join(to)
    message.set_content(body)
    with smtplib.SMTP(host, port) as smtp:
        smtp.starttls()
        if username:
            smtp.login(username, password or "")
        smtp.send_message(message)
