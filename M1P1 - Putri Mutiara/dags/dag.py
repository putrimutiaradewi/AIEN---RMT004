
"""Airflow DAG: validate_raw -> initialize_schemas -> Bronze -> Silver -> gate -> Gold -> validate_gold.

Every task shares one ``pipeline_run_id`` (created by validate_raw, passed through XCom) and records
its status in the ``ops`` schema. A failing task stops everything downstream of it.
"""
from __future__ import annotations

import logging
import sys
from datetime import datetime, timedelta
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[1]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from airflow import DAG

try:
    from airflow.providers.standard.operators.python import PythonOperator
except ImportError:
    from airflow.operators.python import PythonOperator

from pipelines.common import (
    RAW_ROOT,
    new_run_id,
    validate_raw,
    initialize_schemas,
    start_run,
    begin_task,
    task_record,
    record_failure,
)
from pipelines.bronze.build_bronze import build_bronze
from pipelines.silver.build_silver import build_silver
from pipelines.quality_gate import quality_gate
from pipelines.gold.build_gold import build_gold, validate_gold
from shared.db import connect

log = logging.getLogger(__name__)

DAG_ID = "omnichannel_retail_p1m1"


def _airflow_ids(context):
    dag_run = context.get("dag_run")
    return (
        getattr(dag_run, "dag_id", None) or DAG_ID,
        getattr(dag_run, "run_id", None),
    )


def _run_id(context):
    run_id = context["ti"].xcom_pull(
        task_ids="initialize_schemas",
        key="pipeline_run_id",
    )
    if not run_id:
        raise RuntimeError(
            "pipeline_run_id is missing from XCom: "
            "initialize_schemas has not completed in this DAG run"
        )
    return run_id


def _safe_record_failure(conn, run_id, task_name, exc):
    """Persist the failure without letting an ops error replace the original exception."""
    try:
        conn.rollback()
        record_failure(conn, run_id, task_name, exc)
        conn.commit()
    except Exception:
        log.exception(
            "Could not record failure of %s for run %s in ops",
            task_name,
            run_id,
        )
        try:
            conn.rollback()
        except Exception:
            pass


def validate_raw_task(**context):
    run_id = new_run_id()
    context["ti"].xcom_push(
        key="pipeline_run_id",
        value=run_id,
    )

    try:
        return validate_raw(RAW_ROOT)

    except Exception as exc:
        # Raw validation runs before the ops schema is guaranteed;
        # create it so the failure stays traceable.
        try:
            dag_id, airflow_run = _airflow_ids(context)

            with connect("local") as conn:
                initialize_schemas(conn)
                start_run(
                    conn,
                    run_id,
                    str(RAW_ROOT),
                    dag_id,
                    airflow_run,
                )
                record_failure(
                    conn,
                    run_id,
                    "validate_raw",
                    exc,
                )

        except Exception:
            log.exception(
                "Could not record raw validation failure for run %s",
                run_id,
            )

        raise


def initialize_task(**context):
    ti = context["ti"]

    run_id = ti.xcom_pull(
        task_ids="validate_raw",
        key="pipeline_run_id",
    )

    if not run_id:
        raise RuntimeError(
            "pipeline_run_id is missing from XCom: "
            "validate_raw has not completed in this DAG run"
        )

    result = ti.xcom_pull(task_ids="validate_raw") or {}
    dag_id, airflow_run = _airflow_ids(context)

    with connect("local") as conn:
        try:
            initialize_schemas(conn)

            start_run(
                conn,
                run_id,
                str(RAW_ROOT),
                dag_id,
                airflow_run,
            )

            task_record(
                conn,
                run_id,
                "validate_raw",
                "SUCCESS",
                result.get("records", 0),
                result.get("records", 0),
                0,
            )

            task_record(
                conn,
                run_id,
                "initialize_schemas",
                "SUCCESS",
            )

        except Exception as exc:
            _safe_record_failure(
                conn,
                run_id,
                "initialize_schemas",
                exc,
            )
            raise

    ti.xcom_push(
        key="pipeline_run_id",
        value=run_id,
    )

    return run_id


def _execute(task_name, fn, **context):
    run_id = _run_id(context)

    with connect("local") as conn:
        try:
            begin_task(conn, run_id, task_name)
            conn.commit()

            result = fn(conn, run_id)

            conn.commit()
            return result

        except Exception as exc:
            _safe_record_failure(
                conn,
                run_id,
                task_name,
                exc,
            )
            raise


def bronze_task(**context):
    return _execute(
        "load_bronze",
        build_bronze,
        **context,
    )


def silver_task(**context):
    return _execute(
        "build_silver",
        build_silver,
        **context,
    )


def gate_task(**context):
    return _execute(
        "quality_gate",
        quality_gate,
        **context,
    )


def gold_task(**context):
    return _execute(
        "build_gold",
        build_gold,
        **context,
    )


def validate_gold_task(**context):
    return _execute(
        "validate_gold_and_record",
        validate_gold,
        **context,
    )


def _on_failure(context):
    """Last resort for failures that bypass the task body (killed worker, timeout): close the open ops row."""
    try:
        task_name = context["task"].task_id
        ti = context["ti"]

        run_id = ti.xcom_pull(
            task_ids="initialize_schemas",
            key="pipeline_run_id",
        )

        if not run_id:
            return

        exc = context.get("exception") or RuntimeError(
            "Task failed or was interrupted before it could record a result"
        )

        with connect("local") as conn:
            still_open = conn.execute(
                """
                SELECT EXISTS(
                    SELECT 1
                    FROM ops.pipeline_tasks
                    WHERE run_id = %s
                      AND task_name = %s
                      AND status = 'RUNNING'
                )
                """,
                (run_id, task_name),
            ).fetchone()[0]

            if still_open:
                record_failure(
                    conn,
                    run_id,
                    task_name,
                    exc,
                )

    except Exception:
        log.exception("on_failure_callback could not update ops")


with DAG(
    dag_id=DAG_ID,
    start_date=datetime(2026, 1, 1),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    default_args={
        "retries": 1,
        "retry_delay": timedelta(minutes=1),
        "on_failure_callback": _on_failure,
    },
    tags=["p1m1", "retail", "local-postgres"],
    doc_md=__doc__,
) as dag:

    # max_active_runs=1: Silver and Gold are rebuilt with TRUNCATE,
    # so two runs must never overlap.

    # Deterministic failures (bad raw data, failed quality gate)
    # are not retried; every task is idempotent otherwise.

    validate = PythonOperator(
        task_id="validate_raw",
        python_callable=validate_raw_task,
        retries=0,
    )

    initialize = PythonOperator(
        task_id="initialize_schemas",
        python_callable=initialize_task,
    )

    bronze = PythonOperator(
        task_id="load_bronze",
        python_callable=bronze_task,
    )

    silver = PythonOperator(
        task_id="build_silver",
        python_callable=silver_task,
    )

    gate = PythonOperator(
        task_id="quality_gate",
        python_callable=gate_task,
        retries=0,
    )

    gold = PythonOperator(
        task_id="build_gold",
        python_callable=gold_task,
    )

    # Avoid collision with the imported validate_gold function.
    validate_gold_operator = PythonOperator(
        task_id="validate_gold_and_record",
        python_callable=validate_gold_task,
    )

    validate >> initialize >> bronze >> silver >> gate >> gold >> validate_gold_operator
