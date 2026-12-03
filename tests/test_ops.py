import smtplib

from etlpipe.notify import format_summary, send_email
from etlpipe.preflight import is_ready, run_preflight
from etlpipe.runner import run_all
from etlpipe.secrets import DictSecretProvider
from mock_pms.app import PmsConfig, default_tenants

from conftest import FAST, NOW, register


def test_preflight_ready_and_not_ready(pms, engine):
    tenants = default_tenants(2)
    with pms(PmsConfig(tenants=tenants, now=NOW)) as (app, url):
        values = register(engine, url, tenants)
        assert is_ready(run_preflight(engine, DictSecretProvider(values), FAST))

        values["demo-b"] = "wrong"
        checks = run_preflight(engine, DictSecretProvider(values), FAST)
        assert not is_ready(checks)
        assert any("demo-b" in name and not ok for name, ok, _ in checks)


def test_preflight_catches_missing_schema(tmp_path):
    from etlpipe.db import make_engine

    empty = make_engine(f"sqlite:///{tmp_path / 'empty.db'}")
    checks = run_preflight(empty, DictSecretProvider({}))
    assert not is_ready(checks) and checks[-1][0] == "schema present"


def test_summary_lists_each_tenant_and_a_total(pms, engine):
    tenants = default_tenants(2)
    with pms(PmsConfig(tenants=tenants, now=NOW)) as (app, url):
        values = register(engine, url, tenants)
        values["demo-b"] = "wrong"
        results = run_all(engine, DictSecretProvider(values), now=NOW, client_kwargs=FAST)
    summary = format_summary(results, NOW)
    assert "demo-a" in summary and "demo-b" in summary and "AuthError" in summary
    assert summary.rstrip().endswith("1/2 tenants succeeded")


def test_email_is_sent_once_with_the_summary(monkeypatch):
    sent = []

    class FakeSMTP:
        def __init__(self, host, port): sent.append(("connect", host, port))
        def __enter__(self): return self
        def __exit__(self, *exc): return False
        def starttls(self): sent.append(("tls",))
        def login(self, user, password): sent.append(("login", user))
        def send_message(self, message): sent.append(("send", message["To"], message.get_content().strip()))

    monkeypatch.setattr(smtplib, "SMTP", FakeSMTP)
    send_email("all good", subject="s", sender="etl@example.com", to=["a@example.com", "b@example.com"],
               host="smtp.example.com", username="u", password="p")
    assert ("send", "a@example.com, b@example.com", "all good") in sent
    assert sum(1 for item in sent if item[0] == "send") == 1
