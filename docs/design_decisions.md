# Design decisions

Notes on the choices behind the platform, and on the problems found while building it.

## Ingestion

### Raw tables are text and jsonb
CSV and Parquet columns land as `text`; JSON documents land whole in a `jsonb` column. A malformed
value or an unexpected type never fails a load. It fails a staging test instead, where it is
visible and attributable. The cost is that typing is repeated in staging, which is where it belongs.

### Idempotent file loads
Every load writes to `raw.ingestion_log` with the file's MD5. A file whose checksum matches its last
successful load is skipped. A file that changed is deleted by `_source_file` and copied again in the
same transaction. Re-running a day, or the whole history, is always safe.

### Schema drift is recorded, not fatal
`raw.schema_registry` keeps every column (CSV/Parquet) and every JSON key path seen per source.
New CSV/Parquet columns are added to the raw table with `alter table ... add column`. New JSON keys
need nothing, because the document is stored whole. Either way the change appears in
`obs_schema_changes`: in this dataset the gateway started sending `data.device.type` on 1 April 2026.

### MySQL extract: watermark with `>=`
The merchant table is extracted with `updated_at >= last watermark`. With `>`, a row updated in the
same second as the previous extract, but committed after it, would be lost for good. `>=` re-reads
the rows at the watermark; `stg_backoffice__merchants` keeps one row per `(merchant_id, updated_at)`.

The back-office table only holds current state, so the bootstrap replays it one day at a time and
extracts after each day. That is the only way to rebuild pricing history from a system that
overwrites rows.

## Modelling

### SCD2 pricing history as a model, not a snapshot
`int_merchants__pricing_history` builds type 2 history from the change records in raw
(gaps-and-islands on a hash of the tracked columns). A dbt snapshot would only see the state at the
moment each snapshot ran, and history would be lost on a rebuild. As a model it can be dropped and
rebuilt from raw at any time. Updates that only touch untracked columns (e.g. legal name) do not
create a new version.

Revenue uses the price that was valid on the **event date** (point-in-time join). Using the current
price would misstate revenue for every merchant whose rate changed, and the ledger tie-out catches
that immediately.

### Incremental fact on the latest delivery time
`fct_payment_events` is incremental (`delete+insert` on `event_id`). The first version filtered on
`loaded_at > max(loaded_at)`. CI then compared the incremental table with a full rebuild and found
rows that differed: when the gateway re-sends an event days later, the re-delivery has a new
`loaded_at`, but the event's first delivery does not, so the row was never re-processed and
`was_redelivered` stayed false.

The watermark is now `last_delivered_at`, the latest delivery of each event. New events, late events
and re-sent events all move it. The CI step `check_incremental_matches_full.py` keeps this honest on
every push.

### Money in integer minor units
All amounts are `bigint` minor units (piastres, halalas, fils). The acquirer report and the GL are in
major units and are converted once, in staging. Fees are rounded half-up per transaction, the same
convention as the finance sub-ledger; rounding the daily total instead would leave cent-level
differences in the tie-out every day.

### Dates in UTC
The first ledger tie-out was off on every single day. The cause: `timestamptz::date` uses the session
time zone (Africa/Cairo, with DST from April), so evening events moved to the next day. Every date is
now derived with `at time zone 'UTC'`. Date spines also dropped their last day while
`generate_series` ran over timestamps in the session time zone; they now use an integer series
(`first_date + n`), which does not depend on the time zone at all.

### Late-arrival window
Events can arrive up to three days late. Two statuses exist so that this is not reported as a break:

* `awaiting_event`: a settlement line whose event has not arrived yet, inside the window
* `provisional`: a ledger day still inside the window, where the sub-ledger may still grow

Both become real breaks once the window has passed.

## Testing

### Test selection in Airflow
The DAG builds dbt in three steps. With the default (eager) indirect selection, a test runs if
*any* of its parents is selected, so tests that read the reconciliation marts ran in the staging step against marts
that had not been rebuilt yet, and failed. The DAG uses `--indirect-selection cautious`: a test runs
in the step that builds all of its parents.

## Operations

### Health check
`obs_pipeline_health` turns freshness, volume, the last dbt build and the settlement match rate into
`ok` / `warn` / `error`. The last Airflow task fails the run on any `error`. A failed file load stays
`error` until a later attempt of the same file succeeds, not for a fixed 24 hours.

### pyarrow 19.0.0
The finance Parquet files failed to load inside Airflow with "Repetition level histogram size
mismatch", while loading fine locally. Airflow's constraints pin pyarrow 19.0.0, which cannot read
the size statistics newer writers add to Parquet files. Fixed in 19.0.1, pinned in the Airflow image.

### dbt in its own virtualenv
dbt and Airflow pin conflicting versions of shared libraries. The Airflow image installs dbt into a
separate virtualenv and puts it at the end of `PATH`.
