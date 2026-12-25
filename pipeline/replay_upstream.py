"""
Plays the upstream systems forward in time.

The full source history sits in data/upstream (extracted from data/upstream.tar.xz). This module
  - copies each day's files into data/landing, the way the gateway, acquirer,
    bank and finance systems would drop them
  - replays the merchant table in the back-office MySQL database to how it
    looked on a given day
"""

import argparse
import csv
import os
import re
import shutil
from datetime import date, timedelta
from pathlib import Path

import pymysql

FILE_DATE = re.compile(r"(\d{4}-\d{2}-\d{2})\.(csv|jsonl|parquet)$")
FILE_SOURCES = ["payments", "acquirer", "bank", "finance", "fx"]
DDL = Path(__file__).resolve().parents[1] / "docker" / "mysql" / "init.sql"


def file_date(path: Path):
    m = FILE_DATE.search(path.name)
    return date.fromisoformat(m.group(1)) if m else None


def backoffice_connection():
    return pymysql.connect(
        host=os.getenv("BACKOFFICE_HOST", "localhost"),
        port=int(os.getenv("BACKOFFICE_PORT", "3306")),
        user=os.getenv("BACKOFFICE_USER", "backoffice"),
        password=os.getenv("BACKOFFICE_PASSWORD", "backoffice"),
        database=os.getenv("BACKOFFICE_DB", "backoffice"),
        autocommit=True,
    )


def landed_through(landing: Path):
    dates = [file_date(p) for p in (landing / "payments").glob("*")] if (landing / "payments").exists() else []
    dates = [d for d in dates if d]
    return max(dates) if dates else None


def upstream_last_date(upstream: Path):
    return max(file_date(p) for p in (upstream / "payments").glob("*") if file_date(p))


def upstream_first_date(upstream: Path):
    return min(file_date(p) for p in (upstream / "payments").glob("*") if file_date(p))


def release_files(upstream: Path, landing: Path, through: date) -> int:
    copied = 0
    for source in FILE_SOURCES:
        (landing / source).mkdir(parents=True, exist_ok=True)
        for path in sorted((upstream / source).glob("*")):
            d = file_date(path)
            target = landing / source / path.name
            if d and d <= through and not target.exists():
                shutil.copy2(path, target)
                copied += 1
    return copied


def load_versions(upstream: Path):
    with (upstream / "_backoffice" / "merchant_versions.csv").open() as f:
        rows = list(csv.DictReader(f))
    for r in rows:
        r["valid_from"] = date.fromisoformat(r["valid_from"])
    return rows


def replay_backoffice(versions, as_of: date) -> int:
    """Upsert every merchant to the version that was live on as_of. Unchanged rows are left alone."""
    latest = {}
    for v in versions:
        if v["valid_from"] <= as_of:
            cur = latest.get(v["merchant_id"])
            if cur is None or v["valid_from"] >= cur["valid_from"]:
                latest[v["merchant_id"]] = v

    conn = backoffice_connection()
    changed = 0
    with conn.cursor() as cur:
        for statement in DDL.read_text().split(";"):
            if statement.strip():
                cur.execute(statement)
        for v in latest.values():
            changed += cur.execute(
                """
                insert into merchants (merchant_id, legal_name, category, country, currency, pricing_tier, mdr_bps,
                                       fixed_fee_minor, risk_level, status, onboarded_at, created_at, updated_at)
                values (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                on duplicate key update
                    pricing_tier = if(values(updated_at) > updated_at, values(pricing_tier), pricing_tier),
                    mdr_bps = if(values(updated_at) > updated_at, values(mdr_bps), mdr_bps),
                    fixed_fee_minor = if(values(updated_at) > updated_at, values(fixed_fee_minor), fixed_fee_minor),
                    risk_level = if(values(updated_at) > updated_at, values(risk_level), risk_level),
                    status = if(values(updated_at) > updated_at, values(status), status),
                    updated_at = greatest(updated_at, values(updated_at))
                """,
                (v["merchant_id"], v["legal_name"], v["category"], v["country"], v["currency"], v["pricing_tier"],
                 int(v["mdr_bps"]), int(v["fixed_fee_minor"]), v["risk_level"], v["status"], v["onboarded_at"],
                 f"{v['onboarded_at']} 06:00:00", v["updated_at"]),
            )
    conn.close()
    return changed


def reset_backoffice():
    conn = backoffice_connection()
    with conn.cursor() as cur:
        cur.execute("drop table if exists merchants")
    conn.close()


def main():
    parser = argparse.ArgumentParser(description="Release upstream data up to a date")
    parser.add_argument("--upstream", type=Path, default=Path(os.getenv("UPSTREAM_DIR", "data/upstream")))
    parser.add_argument("--landing", type=Path, default=Path(os.getenv("LANDING_DIR", "data/landing")))
    group = parser.add_mutually_exclusive_group(required=True)
    group.add_argument("--through", type=date.fromisoformat)
    group.add_argument("--next-day", action="store_true")
    args = parser.parse_args()

    if args.next_day:
        current = landed_through(args.landing)
        if current is None:
            raise SystemExit("nothing has landed yet, run the bootstrap first")
        through = current + timedelta(days=1)
        if through > upstream_last_date(args.upstream):
            print(f"no upstream data after {current}")
            return
    else:
        through = args.through

    copied = release_files(args.upstream, args.landing, through)
    changed = replay_backoffice(load_versions(args.upstream), through)
    print(f"released through {through}: {copied} files, {changed} back-office rows written")


if __name__ == "__main__":
    main()
