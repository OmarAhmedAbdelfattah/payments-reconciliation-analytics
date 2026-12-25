"""
Local entry point for the whole pipeline, also used by the Airflow DAG.

    python -m pipeline unpack
    python -m pipeline bootstrap --through 2026-06-20
    python -m pipeline daily
    python -m pipeline reset
"""

import argparse
import os
import subprocess
from datetime import date, datetime, timedelta
from pathlib import Path


from pipeline import replay_upstream as upstream
from ingestion.common import warehouse_connection
from ingestion.extract_mysql import extract
from ingestion.load_files import load_all

ROOT = Path(__file__).resolve().parents[1]
UPSTREAM = Path(os.getenv("UPSTREAM_DIR", ROOT / "data" / "upstream"))
ARCHIVE = ROOT / "data" / "upstream.tar.xz"
LANDING = Path(os.getenv("LANDING_DIR", ROOT / "data" / "landing"))
DBT_DIR = ROOT / "dbt"


def run_id(prefix):
    return os.getenv("RUN_ID", f"{prefix}__{datetime.now():%Y%m%dT%H%M%S}")


def dbt(*args, rid):
    env = {**os.environ, "PIPELINE_RUN_ID": rid}
    cmd = ["dbt", *args, "--project-dir", str(DBT_DIR), "--profiles-dir", str(DBT_DIR)]
    print("$", " ".join(cmd), flush=True)
    result = subprocess.run(cmd, env=env)
    if result.returncode != 0:
        raise SystemExit(result.returncode)


def unpack(args=None):
    """Extracts the upstream source files (data/upstream.tar.xz) if they are not there yet."""
    import tarfile

    if (UPSTREAM / "payments").exists():
        print(f"upstream files already in {UPSTREAM}")
        return
    UPSTREAM.parent.mkdir(parents=True, exist_ok=True)
    with tarfile.open(ARCHIVE, "r:xz") as tar:
        tar.extractall(UPSTREAM.parent, filter="data")
    print(f"extracted {ARCHIVE.name} into {UPSTREAM.parent}")


def ingest(day: date, rid: str):
    totals, failures = load_all(LANDING, rid)
    for source, t in totals.items():
        print(f"  {source}: {t}")
    rows, watermark = extract(day, rid)
    print(f"  backoffice: {rows} rows since {watermark}")
    if failures:
        raise SystemExit(f"{failures} file(s) failed to load")


def bootstrap(args):
    rid = run_id("bootstrap")
    unpack()
    start = upstream.upstream_first_date(UPSTREAM)
    versions = upstream.load_versions(UPSTREAM)
    print(f"releasing upstream data {start} .. {args.through}")
    upstream.release_files(UPSTREAM, LANDING, args.through)

    # the back-office table only holds current state, so history is captured
    # by replaying it one day at a time and extracting after each day
    day = start
    while day <= args.through:
        upstream.replay_backoffice(versions, day)
        extract(day, rid)
        day += timedelta(days=1)

    totals, failures = load_all(LANDING, rid)
    for source, t in totals.items():
        print(f"  {source}: {t}")
    if failures:
        raise SystemExit(f"{failures} file(s) failed to load")
    if not args.skip_dbt:
        dbt("seed", rid=rid)
        dbt("build", "--full-refresh", "--exclude", "resource_type:seed", rid=rid)


def daily(args):
    rid = run_id("daily")
    current = upstream.landed_through(LANDING)
    if current is None:
        raise SystemExit("run the bootstrap first")
    day = current + timedelta(days=1)
    if day > upstream.upstream_last_date(UPSTREAM):
        print(f"no upstream data after {current}; nothing to do")
        return
    upstream.release_files(UPSTREAM, LANDING, day)
    upstream.replay_backoffice(upstream.load_versions(UPSTREAM), day)
    ingest(day, rid)
    if not args.skip_dbt:
        dbt("build", "--exclude", "resource_type:seed", rid=rid)


def reset(args):
    import shutil

    if LANDING.exists():
        shutil.rmtree(LANDING)
    conn = warehouse_connection()
    conn.autocommit = True
    with conn.cursor() as cur:
        cur.execute("select schema_name from information_schema.schemata where schema_owner = current_user")
        for (schema,) in cur.fetchall():
            if schema != "public":
                cur.execute(f'drop schema "{schema}" cascade')
    conn.close()
    upstream.reset_backoffice()
    print("landing folder, warehouse schemas and back-office table removed")


def main():
    parser = argparse.ArgumentParser(prog="python -m pipeline")
    sub = parser.add_subparsers(dest="command", required=True)

    sub.add_parser("unpack", help="extract the upstream source files").set_defaults(func=unpack)

    b = sub.add_parser("bootstrap", help="load history up to a date and build everything")
    b.add_argument("--through", type=date.fromisoformat, required=True)
    b.add_argument("--skip-dbt", action="store_true")
    b.set_defaults(func=bootstrap)

    d = sub.add_parser("daily", help="release the next day of upstream data and run the pipeline")
    d.add_argument("--skip-dbt", action="store_true")
    d.set_defaults(func=daily)

    r = sub.add_parser("reset", help="drop everything that the pipeline created")
    r.set_defaults(func=reset)

    args = parser.parse_args()
    args.func(args)


if __name__ == "__main__":
    main()
