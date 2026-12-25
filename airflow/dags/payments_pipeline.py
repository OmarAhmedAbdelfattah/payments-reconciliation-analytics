"""
Daily payments pipeline.

    replay_upstream  ->  ingest (5 file sources + MySQL in parallel)  ->  dbt (staging -> marts -> observability)
                       ->  health check

`replay_upstream` stands in for the real upstream systems: it releases the next day of
source files. In a real deployment it is removed and the ingest tasks pick up whatever
has landed.
"""

import logging
import os
from datetime import date, datetime, timedelta
from pathlib import Path

from airflow.decorators import dag, task, task_group
from airflow.exceptions import AirflowFailException, AirflowSkipException
from airflow.operators.bash import BashOperator
from airflow.models.param import Param

PROJECT = Path(os.getenv("PROJECT_DIR", "/opt/project"))
UPSTREAM = PROJECT / "data" / "upstream"
LANDING = PROJECT / "data" / "landing"
# cautious: a test only runs in a step when every model it reads was built in that step
DBT_FLAGS = f"--indirect-selection cautious --project-dir {PROJECT}/dbt --profiles-dir {PROJECT}/dbt"
FILE_SOURCES = ["payments", "acquirer", "bank", "finance", "fx"]

log = logging.getLogger(__name__)


def notify_failure(context):
    # hook for Slack/Teams/email; kept as a log line so the project runs without credentials
    ti = context["task_instance"]
    log.error("pipeline failure: dag=%s task=%s run=%s", ti.dag_id, ti.task_id, context["run_id"])


default_args = {
    "owner": "data-platform",
    "retries": 2,
    "retry_delay": timedelta(minutes=int(os.getenv("RETRY_DELAY_MINUTES", "2"))),
    "on_failure_callback": notify_failure,
}


@dag(
    dag_id="payments_daily",
    description="Ingest, transform and reconcile one day of payments data",
    schedule="0 5 * * *",
    start_date=datetime(2026, 12, 1),
    catchup=False,
    max_active_runs=1,
    default_args=default_args,
    tags=["payments", "reconciliation"],
)
def payments_daily():

    @task
    def replay_upstream() -> str:
        from pipeline import replay_upstream as upstream

        current = upstream.landed_through(LANDING)
        if current is None:
            raise AirflowFailException("landing is empty, trigger payments_bootstrap first")
        day = current + timedelta(days=1)
        if day > upstream.upstream_last_date(UPSTREAM):
            raise AirflowSkipException(f"no upstream data after {current}")
        upstream.release_files(UPSTREAM, LANDING, day)
        upstream.replay_backoffice(upstream.load_versions(UPSTREAM), day)
        return day.isoformat()

    @task_group
    def ingest(business_date: str):

        @task(task_id="load_files", map_index_template="{{ task.op_kwargs['source'] }}")
        def load_source(source: str, **context):
            from ingestion.load_files import load_all

            totals, failures = load_all(LANDING, context["run_id"], sources=[source])
            log.info("%s: %s", source, totals.get(source))
            if failures:
                raise RuntimeError(f"{failures} {source} file(s) failed")

        @task
        def extract_backoffice(day: str, **context):
            from ingestion.extract_mysql import extract

            rows, watermark = extract(date.fromisoformat(day), context["run_id"])
            log.info("backoffice.merchants: %s rows since %s", rows, watermark)

        load_source.expand(source=FILE_SOURCES)
        extract_backoffice(business_date)

    env = {"PIPELINE_RUN_ID": "{{ run_id }}", **{k: v for k, v in os.environ.items()
                                                  if k.startswith(("WAREHOUSE_", "DBT_"))}}

    # staging is tested on its own first so bad source data stops the run before the heavy models
    dbt_staging = BashOperator(
        task_id="dbt_build_staging",
        bash_command=f"dbt build --select path:models/staging {DBT_FLAGS}",
        env=env, append_env=True,
    )
    dbt_marts = BashOperator(
        task_id="dbt_build_marts",
        bash_command=f"dbt build --select path:models/intermediate path:models/marts path:tests {DBT_FLAGS}",
        env=env, append_env=True,
    )
    dbt_observability = BashOperator(
        task_id="dbt_build_observability",
        bash_command=f"dbt build --select path:models/observability {DBT_FLAGS}",
        env=env, append_env=True,
        trigger_rule="all_done",
    )

    @task(trigger_rule="all_done")
    def health_check():
        from ingestion.common import warehouse_connection

        conn = warehouse_connection()
        with conn.cursor() as cur:
            cur.execute("select check_name, status, detail from observability.obs_pipeline_health order by 1")
            checks = cur.fetchall()
        conn.close()
        for name, status, detail in checks:
            log.info("%-35s %-5s %s", name, status, detail)
        errors = [c for c in checks if c[1] == "error"]
        if errors:
            raise AirflowFailException(f"{len(errors)} health check(s) in error: {[c[0] for c in errors]}")

    day = replay_upstream()
    ingest(day) >> dbt_staging >> dbt_marts >> dbt_observability >> health_check()


@dag(
    dag_id="payments_bootstrap",
    description="Unpack the source history and load it up to a date (run once)",
    schedule=None,
    start_date=datetime(2026, 12, 1),
    catchup=False,
    default_args={"owner": "data-platform"},
    params={"through": Param("2026-06-20", type="string", description="last business date to load")},
    tags=["payments", "setup"],
)
def payments_bootstrap():

    unpack = BashOperator(
        task_id="unpack_upstream",
        bash_command=f"cd {PROJECT} && python -m pipeline unpack",
    )
    bootstrap = BashOperator(
        task_id="bootstrap_through_date",
        bash_command=f"cd {PROJECT} && python -m pipeline bootstrap --through {{{{ params.through }}}}",
        env={"RUN_ID": "{{ run_id }}"}, append_env=True,
    )
    unpack >> bootstrap


payments_daily()
payments_bootstrap()
