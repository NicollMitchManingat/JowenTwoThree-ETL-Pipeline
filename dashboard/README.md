# Jowen Two Three business dashboard

A Python-only Streamlit application with Plotly charts, sourced from the real Supabase reporting warehouse. It has no separately maintained HTML or JavaScript frontend and does not require a hosted Site.

## Run

Open PowerShell at the ETL repository root:

```powershell
.\.venv\Scripts\python.exe -m pip install -r requirements.txt
.\.venv\Scripts\python.exe -B -m streamlit run dashboard/app.py
```

Open **http://127.0.0.1:8501**. The development server listens on loopback, not the public network. Stop it with Ctrl+C. Local PostgreSQL is not required; the dashboard reads Supabase.

This workspace already has its reporting credentials. On a fresh workspace, prepare the private Supabase bootstrap profile documented in [warehouse setup](../docs/load/supabase-warehouse.md), then run once:

```powershell
.\.venv\Scripts\python.exe -B -m pipelines.dashboard_setup
```

Setup creates the dedicated `jowen_dashboard_reader` login and saves independent credentials in gitignored `.env.dashboard`. The login inherits only `etl_reporting_reader`: SELECT on the calendar and three reporting facts, no INSERT, UPDATE, DELETE, DDL or elevated role attributes. Existing accounts are not given a new password. The dashboard verifies the effective table privileges and uses a repeatable-read, read-only transaction for each fetch. It never reads the POS directly, applies migrations, or performs ETL writes.

## What you can demonstrate

- Paid sales, refunds, net revenue, paid orders, average paid order value and recorded customers.
- All-history, last-30-day, last-7-day and custom date filters.
- Equally long preceding-period comparisons only when that entire period is covered; zero/negative baselines do not produce misleading percentage changes.
- Interactive daily/weekly/monthly revenue charts and average customer traffic by weekday.
- Current inventory health with low-stock/out-of-stock replenishment signals.
- A sortable, scrollable daily business report and a CSV download of all selected dates.
- Source-capture timestamps, dashboard-fetch timestamps, refresh and metric definitions.

The reporting facts contain daily summaries, not product names or raw transactions. The inventory panel therefore shows item counts and does not invent SKU detail. Inventory uses its actual capture timestamp and remains independent of the sales date filter. Weekday traffic averages include zero-activity dates, and the page labels these as observed patterns rather than forecasts. Peak hour is a daily measure, not an hourly traffic dataset.

Financial metrics and CSV exports retain exact Decimal values. Chart coordinates and numeric table display use floating-point values for visualization. Paid sales are before refunds; refunds are movements recorded within the selected period. A refund-to-sales ratio is not an order-level refund rate. Recorded customers are traffic counts, not identified unique customers.

Data is cached for up to 60 seconds. **Refresh from Supabase** clears that cache and reads current warehouse facts. New POS activity appears after a new approved ETL load; refreshing the dashboard does not run ETL. A warehouse or credential failure shows an explicit error, and an empty warehouse shows an empty state without sample financial values.

## Verification and privacy

Issue [#39](https://github.com/NicollMitchManingat/JowenTwoThree-ETL-Pipeline/issues/39) tracks this dashboard. The first hosted load is documented in [the #38 verification](../docs/load/supabase-verification-2026-12-02.md).

Implementation history for #39:

- [39d5ff1](https://github.com/NicollMitchManingat/JowenTwoThree-ETL-Pipeline/commit/39d5ff1) implements the Python dashboard, restricted reporting login, metrics, charts, filters and CSV export.
- [c806ccc](https://github.com/NicollMitchManingat/JowenTwoThree-ETL-Pipeline/commit/c806ccc) adds desktop/mobile toolbar clearance and normal label spacing to address the clipped overview heading.

The implementation passed 176 tests and lint; the heading adjustment also passed the targeted Streamlit rendering/filter test and lint. Issue closure is requested by the user with the browser-verification limitation below retained; no desktop/mobile screenshot verification is claimed.

On December 2, 2026, the warehouse contained 104 daily sales/traffic summaries and a current 97-item inventory snapshot. The reporting totals reconciled to paid sales of 2,676,232.88, refunds of 719.00, net revenue of 2,675,513.88, 4,002 paid orders and 10,214 recorded customers. These are historical evidence, not hard-coded dashboard values.

Tests cover exact money/CSV values, corrupt financial values, orphan dates, missing daily coverage, inventory reconciliation, empty data, period comparisons and Streamlit date-filter/chart interactions. An additional local verification exercises the app against the real restricted Supabase reporting login. Automated browser screenshots were unavailable in this environment; desktop/mobile visual review remains an explicit manual check.

Optional private audit export:

```powershell
.\.venv\Scripts\python.exe -B -m pipelines.dashboard --export data/verification/dashboard_report.json
```

Exports are restricted to the gitignored `data/` folder. Neither these datasets, `.env.dashboard`, other credentials, nor `tuts.txt` should be committed. Do not expose the local app publicly without an appropriate authenticated hosting environment and access controls.
