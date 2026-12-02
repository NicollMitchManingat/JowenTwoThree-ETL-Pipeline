# Supabase warehouse setup and operation

The selected hosted warehouse is project `zdknsnxbnmtmaqehbquk`, using the session pooler at `aws-1-ap-southeast-1.pooler.supabase.com:5432`, database `postgres`, and private reporting schema `dw_analytics`. The operational POS source remains separate and read-only.

The approved historical load and exact replay were verified on December 2, 2026. See [the recorded load evidence](supabase-verification-2026-12-02.md) for reconciled counts, financial totals and immutable run identities.

## Configuration and one-time setup

`WAREHOUSE_TARGET` in the process environment or gitignored `.env` selects `local` or `supabase`; the default is `local`. The selected profile must have a password. Hosted mode never falls back to local credentials. Demo runs always select the independent local profile, regardless of the live target.

| File | Purpose |
| --- | --- |
| `.env` | POS source configuration and `WAREHOUSE_TARGET` selection |
| `.env.warehouse.local` | Existing independent local reporting/demo credentials |
| `.env.warehouse.supabase.admin` | Private bootstrap settings and administrator database password |
| `.env.warehouse.supabase` | Generated restricted loader credentials for routine hosted loads |

The old `.env.warehouse` and `.env.warehouse.admin` profiles are not used. All credential profiles are gitignored. Passwords are passed as separate psycopg parameters, so use the literal password rather than a percent-encoded URL password. Warehouse profiles disable dotenv interpolation so `${...}` remains literal. Quoted dotenv values must escape embedded quote/backslash characters; the setup writer handles generated credentials automatically.

The bootstrap profile contains these non-secret connection fields, plus the password entered privately:

```dotenv
WAREHOUSE_TARGET=supabase
WAREHOUSE_PROJECT_ID=zdknsnxbnmtmaqehbquk
WAREHOUSE_DB_HOST=aws-1-ap-southeast-1.pooler.supabase.com
WAREHOUSE_DB_PORT=5432
WAREHOUSE_DB_NAME=postgres
WAREHOUSE_DB_USER=postgres.zdknsnxbnmtmaqehbquk
WAREHOUSE_DB_SSLMODE=require
WAREHOUSE_MAX_DATABASE_BYTES=524288000
WAREHOUSE_MINIMUM_FREE_BYTES=67108864
WAREHOUSE_ALLOW_DEMO=false
```

The budget above is a conservative application limit of 500 MiB with 64 MiB reserved headroom. It is not a claim about the purchased plan or physical free disk. Adjust it to the operator's intended database budget. Hosted preflight measures `pg_database_size(current_database())` and adds a conservative pending-batch estimate plus reserve. It does not inspect laptop disk space or guarantee physical capacity on the server.

Review the schema/roles/RLS SQL without connecting, then provision after entering the actual password locally:

```powershell
.\.venv\Scripts\python.exe -B -m pipelines.load.setup --print-sql
.\.venv\Scripts\python.exe -B -m pipelines.load.setup
```

Setup rejects the known or configured POS project, inspects existing warehouse tables, and creates only the independent reporting schema/tables and roles. It never drops business records or resets an existing loader password. Existing restricted credentials must be recoverable to reuse an existing loader. Generated credentials are saved before DDL commit for recovery; an unsuccessful attempt does not newly activate the target. Setup activates `WAREHOUSE_TARGET=supabase` in `.env` only after the runtime login passes schema, privilege, RLS and storage checks.

The nine warehouse tables have RLS enabled. API roles `anon` and `authenticated` receive no schema/table/sequence access. The schema is not added to the Data API's exposed schemas. The loader inherits `etl_warehouse_writer`, has no superuser/bypass-RLS/database-creation/role-creation/replication privileges, and receives no fact DELETE or DDL privileges. Runtime validation refuses administrator identities. Reporting and approved log/quarantine maintenance use separate group roles.

The bootstrap file remains available for an explicit setup retry; normal loads never read it. Keep it private and remove it locally when no longer needed under your credential-retention policy.

## Run the pipeline

With hosted mode activated, live commands do not require starting local PostgreSQL:

```powershell
# Previous three completed business dates, Asia/Manila.
.\.venv\Scripts\python.exe -B -m pipelines.run

# Preview and validate the selected target without writing packages or target rows.
.\.venv\Scripts\python.exe -B -m pipelines.run --dry-run

# Explicit historical dates; choose bounds that cover the current source.
.\.venv\Scripts\python.exe -B -m pipelines.run --start-date 2026-08-20 --end-date 2026-11-30

# Replay a specific approved live package.
.\.venv\Scripts\python.exe -B -m pipelines.load.run --manifest 'data/silver/REPLACE_WITH_TRANSFORM_RUN/manifest.json'
```

Inventory records its actual capture date. Historical sales/refunds/traffic are daily summaries; current inventory is not assigned to historical dates. Exact successful replay returns `SKIPPED`. Fresh packages can refresh dates while stale snapshots cannot replace newer facts. All reporting writes, success lineage, ledger and success logs commit together only after exact value/financial reconciliation.

Demo and native fault tests remain local:

```powershell
.\.venv\Scripts\python.exe -B tools/local_warehouse.py
.\.venv\Scripts\python.exe -B -m pipelines.run --demo
$env:WAREHOUSE_TEST_DATABASE = 'jowen_analytics_demo'
.\.venv\Scripts\python.exe -B -m pytest -p no:cacheprovider -o addopts='' -q
Remove-Item Env:WAREHOUSE_TEST_DATABASE
```

`tools/run_daily.ps1` starts local PostgreSQL only when the selected run needs a local warehouse. Scheduler registration remains a separate operator action.

To use local reporting for one terminal session without changing the saved hosted selection:

```powershell
$env:WAREHOUSE_TARGET = 'local'
.\.venv\Scripts\python.exe -B tools/local_warehouse.py
.\.venv\Scripts\python.exe -B -m pipelines.run
Remove-Item Env:WAREHOUSE_TARGET
```

## Inspect hosted reporting data

In the SQL editor or a PostgreSQL client connected to the new project:

```sql
SELECT SUM(total_sales) AS sales, SUM(refund_amount) AS refunds,
       SUM(net_sales) AS net_sales, SUM(total_orders) AS orders
FROM dw_analytics.fact_sales_summary;

SELECT SUM(total_customers) AS customers
FROM dw_analytics.fact_traffic_summary;

SELECT * FROM dw_analytics.fact_inventory_summary ORDER BY snapshot_at DESC;

SELECT load_run_id, table_name, status, records_loaded, records_rejected
FROM dw_analytics.load_log ORDER BY load_end_ts DESC LIMIT 12;
```

Select `dw_analytics` in Table Editor when browsing warehouse tables. Routine database clients use the restricted runtime profile, rather than the bootstrap administrator. Credentials and record-level source data must never be committed.

For connection modes and TLS, see [Supabase's connection documentation](https://supabase.com/docs/guides/database/connecting-to-postgres).
