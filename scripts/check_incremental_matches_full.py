"""Rebuilds fct_payment_events from scratch next to the incremental table and compares them row by row. The downstream models are rebuilt too, since the full refresh drops the views that depend on it."""

import subprocess
import sys
from pathlib import Path

from ingestion.common import warehouse_connection

ROOT = Path(__file__).resolve().parents[1]

conn = warehouse_connection()
conn.autocommit = True
with conn.cursor() as cur:
    cur.execute("drop table if exists public.incremental_copy")
    cur.execute("create table public.incremental_copy as select * from core.fct_payment_events")

subprocess.run(
    ["dbt", "run", "--select", "fct_payment_events+", "--full-refresh", "-q",
     "--project-dir", str(ROOT / "dbt"), "--profiles-dir", str(ROOT / "dbt")],
    check=True,
)

with conn.cursor() as cur:
    cur.execute(
        """
        select
            (select count(*) from public.incremental_copy),
            (select count(*) from core.fct_payment_events),
            (select count(*) from (
                (select * from public.incremental_copy except select * from core.fct_payment_events)
                union all
                (select * from core.fct_payment_events except select * from public.incremental_copy)
            ) as d)
        """
    )
    incremental, full, differing = cur.fetchone()
    cur.execute("drop table public.incremental_copy")
conn.close()

print(f"incremental rows: {incremental:,}  full refresh rows: {full:,}  differing rows: {differing:,}")
sys.exit(1 if differing or incremental != full else 0)
