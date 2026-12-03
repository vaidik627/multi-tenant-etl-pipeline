# Multi-Tenant ETL Pipeline

An incremental data pipeline that pulls from the same kind of source API for many tenants and lands the data in a relational database, a bit like a SaaS company onboarding one customer after another.

It handles the parts that make multi-tenant pipelines hard in practice: onboarding a new tenant without a deploy, loading only what changed, surviving flaky APIs and expiring tokens, and making sure one broken tenant never blocks the rest.

> All code here is original and runs against a mock API with synthetic data. The same code runs on SQLite for local work and on PostgreSQL in CI.

## What it does

```
 tenants table (registry)                 mock PMS API (FastAPI)
 name, base_url, client_id, secret_ref    /oauth/token  /v1/<tenant>/<table>?updated_since=
        |                                          ^
        v                                          |
 runner: one task per active tenant, in parallel   |
        |                                          |
        v                                          |
 PmsClient -- token refresh, retries, backoff -----+
        |
        v
 loader: full (windowed) on first run, incremental after that
        |
        v
 raw_patients / raw_appointments / raw_invoices   (upsert, JSON payload kept as received)
 sync_state                                        (watermark per tenant + table)
        |
        v
 one summary message per run
```

| Concern | Approach |
|---|---|
| Onboarding a tenant | Insert one row in `tenants`. The next run picks it up, with no code change or redeploy |
| First load | Patients load in full. Large tables (appointments, invoices) load only the last 24 months |
| Later runs | Incremental: only rows with `updated_at >=` the stored watermark |
| Re-runs and crashes | Upserts on `(tenant, id)` make every load idempotent; commits are per page and the watermark moves only after all pages succeed |
| Flaky API | Retries with exponential backoff and jitter, honouring `Retry-After` |
| Expiring tokens | A 401 triggers one token refresh and a retry of the same request |
| Bad credentials | Fail fast (never retried), reported for that tenant only |
| One table failing | Recorded, the remaining tables for that tenant still load |
| Secrets | The registry stores only a reference (`secret_ref`); the value comes from a `SecretProvider` (environment variables here, a secret manager in production) |
| Operations | `preflight` checks the database, schema, registry and every tenant's login before a job starts, and a run ends with one summary message (optionally by email) |

## Try it

```bash
python -m venv .venv && source .venv/bin/activate    # Windows: .venv\Scripts\activate
pip install -r requirements.txt

# terminal 1: a flaky source API
FLAKY_RATE=0.1 TOKEN_MAX_REQUESTS=8 uvicorn mock_pms.app:app --port 8766

# terminal 2
export DATABASE_URL=sqlite:///demo.db
export ETL_SECRET_DEMO_A=secret-0 ETL_SECRET_DEMO_B=secret-1 ETL_SECRET_DEMO_C=secret-2
python -m etlpipe init-db
python -m etlpipe seed-demo --base-url http://127.0.0.1:8766
python -m etlpipe preflight
python -m etlpipe run
```

First run, then a second run after the source changed some rows:

```
ETL run 2026-12-03T06:26:46Z
tenant          rows  retry  tokens  status
demo-a           205      2       0  OK
demo-b           208      0       0  OK
demo-c           202      1       0  OK
3/3 tenants succeeded

ETL run 2026-12-03T06:26:49Z
tenant          rows  retry  tokens  status
demo-a            15      0       0  OK
demo-b             8      0       0  OK
demo-c             3      1       0  OK
3/3 tenants succeeded
```

To use PostgreSQL, set `DATABASE_URL=postgresql+psycopg://user:pass@host/db`.

## Tests

```bash
pip install -r requirements-dev.txt
pytest                                                                   # SQLite
TEST_DATABASE_URL=postgresql+psycopg://postgres:postgres@localhost/etl_test pytest   # PostgreSQL
```

CI runs the suite on both. The tests start the mock API on a real local port and check that:
- the first load is full for patients and windowed for large tables
- a later run fetches only the changed rows and applies updates and new rows
- re-running without changes leaves the data identical
- a new tenant is loaded by the next run with no code change
- a tenant with a wrong secret, or a missing secret, fails alone
- a flaky API with expiring tokens still produces complete data
- preflight reports READY or NOT READY correctly, and the summary and email are sent once

## Running it on a schedule

The job is a single command, so it fits an Azure Container Apps Job, a Kubernetes CronJob or cron. Typical setup:

1. Build the image, run `etlpipe preflight` first and `etlpipe run` second.
2. Give the job a managed identity and back `SecretProvider` with a secret manager.
3. Use a cron trigger and one retry-free execution; the pipeline's own retries handle transient errors.

(These deployment steps are a description, not something this repo automates.)

## Layout

```
mock_pms/   fake multi-tenant source API (tokens, pagination, failure injection, /admin/mutate)
etlpipe/    db (schema + portable upsert), client, loader, runner, preflight, notify, secrets, CLI
tests/      integration tests
```

## License

MIT
