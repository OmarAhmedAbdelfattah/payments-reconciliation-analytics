# Payments Reconciliation & Unit Economics Platform

An end-to-end data platform for a card-payments PSP operating in Egypt, Saudi Arabia and the UAE.
It ingests data from five upstream systems in four formats, models it with dbt on Postgres,
reconciles money across three layers (transactions, bank, general ledger), and reports
merchant unit economics, all orchestrated with Airflow and monitored by its own
observability layer.

The source files ship with the repo (`data/upstream.tar.xz`). They are not from any employer, but they are modelled
on the payment, settlement, bank and ledger data I worked with, and they carry the problems I dealt with on the job:
re-sent events, late files, missing settlements, acquirer overbilling, short bank deposits and ledger postings in
the wrong period.

![Executive overview](docs/images/executive_overview.png)

## Background

In my years in fintech, reconciliation was the work that never stopped: settlement files that arrive late,
an acquirer that bills a few basis points over contract, bank deposits that come in short, ledger postings that
land in the wrong month. Most teams start this in spreadsheets. I built this project to show how I would set it up
as a tested pipeline instead, where every break is a row with a status and finance can see each morning whether the
numbers tie out.

---

## Business questions

| Team | Question | Model |
|---|---|---|
| Finance ops | Did the acquirer settle every captured payment, at the right amount and fee? | `fct_settlement_recon` |
| Finance ops | Which settlement lines are duplicated or unknown to us? | `fct_settlement_recon` |
| Treasury | Did every settlement batch arrive in the bank, in full? | `fct_batch_bank_recon` |
| Accounting | Does the general ledger agree with the payments sub-ledger, daily and at month end? | `rpt_gl_tieout_daily`, `rpt_gl_tieout_monthly` |
| Finance / Partnerships | How much did the acquirer overcharge us, and on which schemes? | `rpt_acquirer_overbilling` |
| Commercial | What is our take rate and margin by merchant, tier and month? | `rpt_merchant_unit_economics_monthly` |
| Data platform | Is every source fresh, complete and passing its tests? | `obs_pipeline_health` |

## Architecture

```mermaid
flowchart LR
    subgraph Upstream
        GW[Payment gateway<br/>webhooks · JSON lines]
        BO[(Back-office<br/>MySQL)]
        ACQ[Acquiring bank<br/>settlement report · CSV]
        BANK[Bank statement · CSV]
        FIN[Finance sub-ledger<br/>journal · Parquet]
        FX[FX reference rates · CSV]
    end

    subgraph Ingestion [Python ingestion]
        LF[load_files.py<br/>checksum · idempotent · schema registry]
        EM[extract_mysql.py<br/>watermark on updated_at]
    end

    subgraph Warehouse [Postgres warehouse · dbt]
        RAW[raw]
        STG[staging]
        INT[intermediate]
        MARTS[core · finance · reconciliation]
        OBS[observability]
    end

    GW & ACQ & BANK & FIN & FX --> LF --> RAW
    BO --> EM --> RAW
    RAW --> STG --> INT --> MARTS
    RAW -. load log & schema registry .-> OBS
    MARTS --> OBS
    MARTS --> PBI[Power BI]
    OBS --> PBI

    AF{{Airflow}} -. orchestrates .-> Ingestion
    AF -. orchestrates .-> Warehouse
```

### Airflow DAG `payments_daily`

```
replay_upstream ─► ingest ─┬─ load_files[payments]   (JSON)     ─┐
                           ├─ load_files[acquirer]   (CSV)       │
                           ├─ load_files[bank]       (CSV)       ├─► dbt_build_staging ─► dbt_build_marts ─► dbt_build_observability ─► health_check
                           ├─ load_files[finance]    (Parquet)   │
                           ├─ load_files[fx]         (CSV)       │
                           └─ extract_backoffice     (MySQL)    ─┘
```

* Staging is built and tested first, so bad source data stops the run before the heavy models.
* Retries with a failure callback (hook for Slack/Teams).
* `health_check` fails the run if any check in `obs_pipeline_health` is in `error`.
* `replay_upstream` releases the next day of source files. It stands in for the real
  source systems and is the only task that would be removed in a real deployment.

## Sources

| Source | System | Format | Load pattern | Issues it carries |
|---|---|---|---|---|
| Payment events | Gateway webhooks | JSON lines, nested | Daily file, kept as `jsonb` in raw | Re-sent events, events up to 3 days late, new field `data.device` from April |
| Merchants | Back-office database | MySQL table | Incremental extract, `updated_at >= watermark` | Pricing, risk and status change over time |
| Settlement report | Acquiring bank | CSV, major units | Daily file | Missing lines, wrong amounts, overcharged fees, duplicates, unknown lines |
| Bank statement | Settlement bank | CSV | Daily file | Missing and short deposits, narratives cut off without the batch id |
| Journal entries | Finance sub-ledger | Parquet, typed | Daily file | Missing and duplicated postings, entries booked to the wrong period |
| FX rates | Central bank | CSV | Business days only | No rates on Fridays and Saturdays |

## Data model

```mermaid
erDiagram
    dim_merchants ||--o{ dim_merchant_pricing_history : "versions (SCD2)"
    dim_merchants ||--o{ fct_payments : ""
    dim_merchant_pricing_history ||--o{ fct_payment_events : "price on event date"
    fct_payments ||--|{ fct_payment_events : ""
    fct_payment_events ||--o| fct_settlement_recon : "matched on payment_id + record type"
    fct_settlement_recon }o--|| fct_batch_bank_recon : "batch"
    dim_date ||--o{ fct_merchant_daily_revenue : ""
    dim_merchants ||--o{ fct_merchant_daily_revenue : ""
```

| Layer | Schema | What happens there |
|---|---|---|
| raw | `raw` | Files and extracts as delivered, text columns or `jsonb`, plus load metadata |
| staging | `staging` | Typing, JSON parsing, unit conversion, de-duplication. Views |
| intermediate | `intermediate` | SCD2 pricing history, calendar-complete FX, matching logic |
| marts | `core`, `finance`, `reconciliation` | Facts, dimensions and reports for BI |
| observability | `observability` | Freshness, volume, schema changes, dbt run and test history |

## Reconciliation logic

**Transaction level** (`fct_settlement_recon`). Every capture, refund and chargeback is matched to the
acquirer report on `payment_id` + record type. The expected fee comes from the acquirer contract seed.

| Status | Meaning | Counts as a break |
|---|---|---|
| `matched` | Amount and fee agree within 1 minor unit | no |
| `pending_settlement` | Not settled yet, still inside the T+3 SLA | no |
| `awaiting_event` | Settled line with no event yet; the event may still arrive late | no |
| `missing_in_settlement` | Not settled after the SLA | yes |
| `amount_mismatch` | Settled at a different gross amount | yes |
| `fee_mismatch` | Gross matches, fee differs from contract | yes |
| `duplicate_in_settlement` | Second or later line for the same payment and record type | yes |
| `unexpected_in_settlement` | Line for a payment we never saw, past the late-arrival window | yes |

**Bank level** (`fct_batch_bank_recon`). Batches are matched to bank credits by the batch id in the
narrative. When the bank cuts the narrative short, a second pass matches on currency, a value
date within two days and an amount within 1%, with one-to-one assignment.

**Ledger level** (`rpt_gl_tieout_daily`, `rpt_gl_tieout_monthly`). MDR revenue, processing cost and
chargeback fees from the sub-ledger are compared with what finance posted. A posting in the wrong
period ties out daily but breaks the monthly view, which is why both exist.

## Results (Jan to Jun 2026)

| | |
|---|---|
| Payments / events | 320k payments, 628k events |
| Processed volume | $13.5M TPV |
| Take rate | 273 bps gross, 128 bps after acquirer and chargeback costs |
| Settlement match rate | 98.6% of settled items |

What the reconciliation found:

* **Acquirer overbilling.** For two weeks in March the acquirer applied 120 bps instead of the
  contracted 80 bps on Meeza cards: 2,032 overcharged lines. Together with scattered overcharges
  on other schemes, the claim is about $850, built per week and scheme in `rpt_acquirer_overbilling`.
* **845 payments never settled** past the T+3 SLA (about $43k of net settlement), and **416 settled at
  the wrong amount**.
* **291 duplicate settlement lines** and 4 lines for payments that do not exist.
* **Two batches missing from the bank** and three deposits short.
* **Ledger:** two days of revenue never posted, one day posted twice, and the January and February
  month-end revenue booked into the following month. The daily tie-out is clean for those two days;
  the monthly one shows the shift.

Commercial view: enterprise merchants carry a 181 bps take rate but only a 16% margin after
processing cost, against 53% for standard-tier merchants. That is the number to bring to the next
pricing negotiation.

## Data quality and observability

106 dbt tests run on every build:

* generic tests on keys, accepted values, relationships and value ranges
* integrity tests: journals balance, `net = gross - fee`, refunds never exceed captures
* CI rebuilds the incremental fact from scratch and compares it row by row with the incremental result

The observability schema answers "can I trust today's numbers?":

| Model | Shows |
|---|---|
| `obs_source_freshness` | Hours since each source last loaded vs the SLA seed; unresolved failed files |
| `obs_ingestion_volume` | Rows per source and day vs the trailing 7-day average |
| `obs_schema_changes` | New columns / JSON fields after a source's first load |
| `obs_dbt_invocations`, `obs_dbt_model_timings`, `obs_dbt_test_results` | Every dbt run, model duration and test result, captured by an `on-run-end` hook |
| `obs_data_quality_daily` | Re-delivery, late-arrival and break rates per day |
| `obs_pipeline_health` | One row per check with `ok` / `warn` / `error`, used by Airflow and the dashboard |

## Dashboards

**Built for:** the finance operations and reconciliation team. KPIs in a side rail, breaks and exceptions in the main area. Every page has the same header: report name, buttons to move between pages, and the date the data runs to.

Power BI report in [powerbi/PaymentsReconciliation.pbix](powerbi/PaymentsReconciliation.pbix), import mode on the
warehouse (server and database are parameters). All measures live in `_Measures` with display folders
(Revenue, Reconciliation, Ledger, Pipeline); cross-currency totals use the USD columns, minor-unit amounts are
only shown per currency.

| Page | What it answers |
|---|---|
| Executive overview | TPV, net revenue, take rate and match rate; monthly trend; take rate and margin by pricing tier; country and category split |
| Reconciliation | Weekly match rate, breaks by day and status, break value by type, acquirer overbilling by week and scheme (the Meeza spike in March), broken bank batches |
| GL tie-out | Daily tie-out heatmap per currency, monthly tie-out with amounts posted from another period; drill-through to the daily lines |
| Merchant unit economics | Margin vs take rate per merchant, tier comparison including refund and chargeback rates, top and bottom merchants by net revenue |
| Pipeline health | Status board from `obs_pipeline_health`, freshness vs SLA per source, daily volume vs its 7-day average, dbt run history, schema changes |

Open `PaymentsReconciliation.pbix` in Power BI Desktop; it opens with the data loaded. To refresh it, run the
pipeline with the Docker stack up first.

Screenshots (exported from Power BI Desktop):

**Reconciliation**

![Reconciliation](docs/images/reconciliation.png)

**GL tie-out**

![GL tie-out](docs/images/gl_tieout.png)

**Merchant unit economics**

![Merchant unit economics](docs/images/merchant_unit_economics.png)

**Pipeline health**

![Pipeline health](docs/images/pipeline_health.png)

## Limitations and next steps

- Volumes are a few months of a mid-sized PSP, so nothing here tests behaviour at real scale.
- Each upstream file has one fixed format. Real acquirers change their files without notice; schema drift is logged
  here, but the column mapping is still manual.
- Transactions are matched on `payment_id`. Real breaks often have no clean key (reference typos, split
  settlements); only the bank level has a fallback match here.

Next steps:

- Run the same dbt project on BigQuery or Snowflake and partition the event fact by date.
- Send the health check result to Slack or email instead of only failing the DAG.
- Add a break-ageing report for the operations team: how long each open break has been open, and its value.
- Agree data contracts with the teams that own the gateway events, so drift is caught before it lands.

## Running it

### With Docker (recommended)

Requirements: Docker Desktop, Git.

```bash
cp .env.example .env            # Windows PowerShell: copy .env.example .env
docker compose up -d --build
```

* Airflow: http://localhost:8080 (admin / admin)
* Postgres warehouse: `localhost:5432`, database `warehouse` (warehouse / warehouse)
* MySQL back office: `localhost:3306`, database `backoffice`

In Airflow, trigger **`payments_bootstrap`** once. It unpacks six months of source files and loads them up to
20 June. Then unpause **`payments_daily`**, or trigger it by hand. Each run releases one more day,
so you can watch the incremental models, freshness checks and late events play out.

### Without Docker

Requirements: Python 3.12, Postgres 16 and MySQL 8 running locally with the credentials in `.env.example`.

```bash
python -m venv .venv
source .venv/bin/activate        # Windows: .venv\Scripts\activate
pip install -r requirements.txt

python -m pipeline bootstrap --through 2026-06-20
python -m pipeline daily         # repeat to move forward one day at a time
```

Other commands: `python -m pipeline reset`, `make lint`, `make docs` (dbt docs on port 8081).

## Repository layout

```
data/upstream.tar.xz  source files for Jan to Jun 2026 (gateway, acquirer, bank, finance, back office)
ingestion/          file loader (CSV, JSON lines, Parquet) and MySQL incremental extract
pipeline/           CLI used locally and by Airflow (unpack, bootstrap, daily, reset) and the day-by-day release of the source files
airflow/            Dockerfile and DAGs
dbt/
  models/staging/         one folder per source system
  models/intermediate/    SCD2 pricing, FX, matching
  models/marts/           core, finance, reconciliation
  models/observability/   pipeline health
  seeds/                  acquirer contract, chart of accounts, freshness SLAs
  tests/                  integrity tests
  macros/                 audit hooks, generic tests, schema naming
docker/             init scripts for Postgres and MySQL
scripts/            CI checks
docs/               design decisions
```

## Design decisions

Short version below. The reasoning, including what went wrong while building it, is in
[docs/design_decisions.md](docs/design_decisions.md).

* **Raw lands as text / jsonb.** Loads never fail on a bad value; typing and its tests live in staging.
* **SCD2 as a model, not a dbt snapshot.** It is rebuilt from raw change records, so a full refresh
  never loses history.
* **Watermark with `>=`.** The MySQL extract re-reads rows at the watermark so same-second updates are
  not lost; staging removes the duplicates.
* **Incremental on the latest delivery time.** That covers late and re-sent events without a
  time-based lookback.
* **Money in integer minor units.** Fees are rounded half-up per transaction, the same way the
  finance sub-ledger does it.
* **All dates derived in UTC.** Egypt's time zone (and its DST) moved events across midnight and broke the
  ledger tie-out until it was fixed.

## Stack

Python · Postgres 16 · MySQL 8 · dbt-core 1.9 · Apache Airflow 2.10 · Docker Compose · GitHub Actions · SQLFluff · Power BI
