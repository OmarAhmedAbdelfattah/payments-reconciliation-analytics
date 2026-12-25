import os
import uuid
from datetime import datetime, timezone

import psycopg2
from psycopg2 import sql

META_COLUMNS = ["_source_file", "_file_date", "_loaded_at", "_load_id"]


def warehouse_connection():
    return psycopg2.connect(
        host=os.getenv("WAREHOUSE_HOST", "localhost"),
        port=int(os.getenv("WAREHOUSE_PORT", "5432")),
        dbname=os.getenv("WAREHOUSE_DB", "warehouse"),
        user=os.getenv("WAREHOUSE_USER", "warehouse"),
        password=os.getenv("WAREHOUSE_PASSWORD", "warehouse"),
    )


def ensure_metadata_tables(cur):
    cur.execute("create schema if not exists raw")
    cur.execute(
        """
        create table if not exists raw.ingestion_log (
            load_id        text primary key,
            run_id         text,
            source         text not null,
            source_format  text not null,
            target_table   text not null,
            file_name      text not null,
            file_date      date,
            checksum       text,
            rows_loaded    integer,
            columns_added  text,
            status         text not null,
            error_message  text,
            started_at     timestamptz not null,
            finished_at    timestamptz
        )
        """
    )
    # every field ever seen per source; new entries are schema changes
    cur.execute(
        """
        create table if not exists raw.schema_registry (
            source          text not null,
            field_path      text not null,
            first_seen_file text not null,
            first_seen_at   timestamptz not null default now(),
            primary key (source, field_path)
        )
        """
    )


def register_fields(cur, source, fields, file_name):
    """Records fields not seen before. Returns them, except on the very first load of a source."""
    cur.execute("select field_path from raw.schema_registry where source = %s", (source,))
    known = {r[0] for r in cur.fetchall()}
    new = sorted(set(fields) - known)
    for f in new:
        cur.execute(
            "insert into raw.schema_registry (source, field_path, first_seen_file) values (%s, %s, %s)",
            (source, f, file_name),
        )
    return new if known else []


def ensure_text_table(cur, table, columns):
    cur.execute(
        "select column_name from information_schema.columns where table_schema = 'raw' and table_name = %s",
        (table,),
    )
    existing = {r[0] for r in cur.fetchall()}
    if not existing:
        cols = [sql.SQL("{} text").format(sql.Identifier(c)) for c in columns + META_COLUMNS]
        cur.execute(sql.SQL("create table raw.{} ({})").format(sql.Identifier(table), sql.SQL(", ").join(cols)))
        return
    for c in columns:
        if c not in existing:
            cur.execute(sql.SQL("alter table raw.{} add column {} text").format(sql.Identifier(table), sql.Identifier(c)))


def copy_rows(cur, conn, table, columns, buffer):
    stmt = sql.SQL("copy raw.{} ({}) from stdin with (format csv, null '')").format(
        sql.Identifier(table), sql.SQL(", ").join(map(sql.Identifier, columns + META_COLUMNS))
    )
    cur.copy_expert(stmt.as_string(conn), buffer)


def last_success_checksum(cur, file_name):
    cur.execute(
        """
        select checksum from raw.ingestion_log
        where file_name = %s and status = 'success'
        order by finished_at desc limit 1
        """,
        (file_name,),
    )
    row = cur.fetchone()
    return row[0] if row else None


class LoadLog:
    def __init__(self, run_id, source, source_format, target_table, file_name, file_date, checksum):
        self.values = dict(
            load_id=uuid.uuid4().hex, run_id=run_id, source=source, source_format=source_format,
            target_table=target_table, file_name=file_name, file_date=file_date, checksum=checksum,
        )
        self.started_at = datetime.now(timezone.utc)

    @property
    def load_id(self):
        return self.values["load_id"]

    def write(self, cur, status, rows=None, columns_added=None, error=None):
        v = self.values
        cur.execute(
            """
            insert into raw.ingestion_log
                (load_id, run_id, source, source_format, target_table, file_name, file_date, checksum,
                 rows_loaded, columns_added, status, error_message, started_at, finished_at)
            values (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, now())
            """,
            (v["load_id"], v["run_id"], v["source"], v["source_format"], v["target_table"], v["file_name"],
             v["file_date"], v["checksum"], rows, ",".join(columns_added) if columns_added else None,
             status, error[:1000] if error else None, self.started_at),
        )


def default_run_id():
    return os.getenv("RUN_ID", f"manual__{datetime.now():%Y%m%dT%H%M%S}")
