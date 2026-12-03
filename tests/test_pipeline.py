from etlpipe.loader import window_start
from etlpipe.runner import run_all
from etlpipe.secrets import DictSecretProvider
from mock_pms.app import PmsConfig, default_tenants

from conftest import FAST, NOW, db_rows, mutate, register, source_rows


def test_first_load_is_full_for_patients_and_windowed_for_big_tables(pms, engine):
    tenants = default_tenants(2)
    with pms(PmsConfig(tenants=tenants, now=NOW)) as (app, url):
        secrets = DictSecretProvider(register(engine, url, tenants))
        results = run_all(engine, secrets, now=NOW, client_kwargs=FAST)

        assert all(r.ok for r in results), [r.error or r.failed_tables for r in results]
        since = window_start(NOW, 24)
        for tenant in tenants:
            assert db_rows(engine, tenant, "patients") == source_rows(app, tenant, "patients", None)
            for table in ("appointments", "invoices"):
                loaded = db_rows(engine, tenant, table)
                assert loaded == source_rows(app, tenant, table, since)
                assert len(loaded) < len(app.state.data[tenant][table]), "old rows must be left out"


def test_incremental_run_fetches_only_changes_and_applies_updates(pms, engine):
    tenants = default_tenants(1)
    with pms(PmsConfig(tenants=tenants, now=NOW)) as (app, url):
        secrets = DictSecretProvider(register(engine, url, tenants))
        run_all(engine, secrets, now=NOW, client_kwargs=FAST)
        served_after_first = app.state.stats["rows_served"]

        mutate(url, "demo-a", count=6, added=4)
        later = "2026-12-02T00:00:00Z"
        results = run_all(engine, secrets, now=later, client_kwargs=FAST)

        assert all(r.ok for r in results)
        assert {t.table: t.mode for t in results[0].tables} == {
            "patients": "incremental", "appointments": "incremental", "invoices": "incremental"}
        fetched = app.state.stats["rows_served"] - served_after_first
        assert 0 < fetched < 40, f"only changed rows should be fetched, got {fetched}"

        since = window_start(NOW, 24)
        for table in ("appointments", "invoices"):
            assert db_rows(engine, "demo-a", table) == source_rows(app, "demo-a", table, since)


def test_rerun_without_changes_is_idempotent(pms, engine):
    tenants = default_tenants(1)
    with pms(PmsConfig(tenants=tenants, now=NOW)) as (app, url):
        secrets = DictSecretProvider(register(engine, url, tenants))
        run_all(engine, secrets, now=NOW, client_kwargs=FAST)
        before = {t: db_rows(engine, "demo-a", t) for t in ("patients", "appointments", "invoices")}
        run_all(engine, secrets, now=NOW, client_kwargs=FAST)
        run_all(engine, secrets, now=NOW, client_kwargs=FAST)
        after = {t: db_rows(engine, "demo-a", t) for t in before}
        assert before == after


def test_new_tenant_is_picked_up_by_the_next_run_without_code_changes(pms, engine):
    tenants = default_tenants(2)
    with pms(PmsConfig(tenants=tenants, now=NOW)) as (app, url):
        first = {"demo-a": tenants["demo-a"]}
        secrets = DictSecretProvider(register(engine, url, first))
        assert [r.tenant for r in run_all(engine, secrets, now=NOW, client_kwargs=FAST)] == ["demo-a"]

        secrets = DictSecretProvider(register(engine, url, tenants))  # onboarding = one registry row
        results = run_all(engine, secrets, now=NOW, client_kwargs=FAST)
        assert [r.tenant for r in results] == ["demo-a", "demo-b"]
        assert results[1].ok and db_rows(engine, "demo-b", "patients")


def test_a_failing_tenant_does_not_stop_the_others(pms, engine):
    tenants = default_tenants(3)
    with pms(PmsConfig(tenants=tenants, now=NOW)) as (app, url):
        secret_values = register(engine, url, tenants)
        secret_values["demo-b"] = "wrong-secret"
        results = {r.tenant: r for r in run_all(engine, DictSecretProvider(secret_values), now=NOW, client_kwargs=FAST)}

        assert results["demo-a"].ok and results["demo-c"].ok
        assert not results["demo-b"].ok and "AuthError" in results["demo-b"].error
        assert not db_rows(engine, "demo-b", "patients")


def test_missing_secret_is_reported_per_tenant(pms, engine):
    tenants = default_tenants(2)
    with pms(PmsConfig(tenants=tenants, now=NOW)) as (app, url):
        secret_values = register(engine, url, tenants)
        del secret_values["demo-a"]
        results = {r.tenant: r for r in run_all(engine, DictSecretProvider(secret_values), now=NOW, client_kwargs=FAST)}
        assert "SecretError" in results["demo-a"].error and results["demo-b"].ok


def test_survives_flaky_api_and_expiring_tokens(pms, engine):
    tenants = default_tenants(3)
    cfg = PmsConfig(tenants=tenants, now=NOW, flaky_rate=0.15, token_max_requests=6)
    with pms(cfg) as (app, url):
        secrets = DictSecretProvider(register(engine, url, tenants))
        results = run_all(engine, secrets, now=NOW, client_kwargs=FAST)

        assert all(r.ok for r in results), [r.error or r.failed_tables for r in results]
        assert sum(r.retries for r in results) > 0
        assert sum(r.token_refreshes for r in results) > 0
        since = window_start(NOW, 24)
        for tenant in tenants:
            assert db_rows(engine, tenant, "appointments") == source_rows(app, tenant, "appointments", since)
