"""
Incremental extract of the merchant table from the back-office MySQL database.

Uses updated_at as a watermark. The extract reads rows with updated_at >= the last
watermark (not >), so rows written in the same second as the previous extract are
not lost; the duplicates this creates are removed in dbt staging.
"""

import argparse
import csv
import io
import os
import sys
from datetime import date, datetime, timezone

import pymysql
from psycopg2 import sql

from ingestion.common import (
    LoadLog,
    copy_rows,
    default_run_id,
    ensure_metadata_tables,
    ensure_text_table,
    register_fields,
    warehouse_connection,
)

TABLE = "backoffice_merchants"
SOURCE = "backoffice"


def backoffice_connection():
    return pymysql.connect(
        host=os.getenv("BACKOFFICE_HOST", "localhost"),
        port=int(os.getenv("BACKOFFICE_PORT", "3306")),
        user=os.getenv("BACKOFFICE_USER", "backoffice"),
        password=os.getenv("BACKOFFICE_PASSWORD", "backoffice"),
        database=os.getenv("BACKOFFICE_DB", "backoffice"),
    )


def current_watermark(cur):
    cur.execute("select to_regclass(%s)", (f"raw.{TABLE}",))
    if cur.fetchone()[0] is None:
        return None
    cur.execute(sql.SQL("select max(updated_at::timestamp) from raw.{}").format(sql.Identifier(TABLE)))
    return cur.fetchone()[0]


def extract(as_of: date, run_id: str, full=False):
    wh = warehouse_connection()
    with wh.cursor() as cur:
        ensure_metadata_tables(cur)
        watermark = None if full else current_watermark(cur)
    wh.commit()

    name = f"mysql:backoffice.merchants:{as_of.isoformat()}"
    log = LoadLog(run_id, SOURCE, "mysql", f"raw.{TABLE}", name, as_of, None)

    try:
        src = backoffice_connection()
        with src.cursor() as scur:
            query = "select * from merchants"
            params = ()
            if watermark is not None:
                query += " where updated_at >= %s"
                params = (watermark,)
            scur.execute(query + " order by updated_at, merchant_id", params)
            columns = [c[0] for c in scur.description]
            records = scur.fetchall()
        src.close()

        meta = [name, as_of.isoformat(), log.started_at.isoformat(), log.load_id]
        buffer = io.StringIO()
        writer = csv.writer(buffer)
        for r in records:
            writer.writerow(["" if v is None else str(v) for v in r] + meta)
        buffer.seek(0)

        with wh.cursor() as cur:
            ensure_text_table(cur, TABLE, columns)
            added = register_fields(cur, SOURCE, columns, name)
            cur.execute(sql.SQL("delete from raw.{} where _source_file = %s").format(sql.Identifier(TABLE)), (name,))
            copy_rows(cur, wh, TABLE, columns, buffer)
            log.values["checksum"] = f"watermark:{watermark}"
            log.write(cur, "success", rows=len(records), columns_added=added)
        wh.commit()
        return len(records), watermark
    except Exception as exc:
        wh.rollback()
        with wh.cursor() as cur:
            log.write(cur, "failed", error=str(exc))
        wh.commit()
        raise
    finally:
        wh.close()


def main():
    parser = argparse.ArgumentParser(description="Extract changed merchants from the back-office database")
    parser.add_argument("--as-of", type=date.fromisoformat, default=datetime.now(timezone.utc).date(),
                        help="business date this extract represents")
    parser.add_argument("--run-id", default=default_run_id())
    parser.add_argument("--full", action="store_true", help="ignore the watermark and extract every row")
    args = parser.parse_args()
    try:
        rows, watermark = extract(args.as_of, args.run_id, args.full)
    except Exception as exc:
        print(f"FAILED: {exc}", file=sys.stderr)
        sys.exit(1)
    print(f"extracted {rows} rows from backoffice.merchants (watermark {watermark})")


if __name__ == "__main__":
    main()
