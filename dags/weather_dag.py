from datetime import timedelta

import pendulum
from airflow.sdk import DAG, Param
from airflow.timetables.trigger import CronTriggerTimetable
from airflow.providers.standard.operators.bash import BashOperator

# Use the "day" parameter if given, otherwise the day before the run.
DAY = ("{{ params.day or macros.ds_add("
       "(dag_run.logical_date or dag_run.run_after).strftime('%Y-%m-%d'), -1) }}")

with DAG(
    dag_id="weather_pipeline",
    schedule=CronTriggerTimetable("0 3 * * *", timezone="UTC"),  # 08:00 Pakistan time
    start_date=pendulum.datetime(2026, 11, 1, tz="UTC"),
    catchup=False,
    max_active_runs=1,
    default_args={"retries": 2, "retry_delay": timedelta(minutes=5)},
    params={"day": Param(None, type=["null", "string"], description="YYYY-MM-DD (optional)")},
    tags=["data-engineering"],
) as dag:
    previous = None
    for task_id, script in [("ingest", "ingest"), ("transform", "transform"),
                            ("quality_check", "quality"), ("load", "load")]:
        task = BashOperator(
            task_id=task_id,
            bash_command=f'python /opt/airflow/src/{script}.py "$DAY"',
            env={"DAY": DAY},
            append_env=True,
            execution_timeout=timedelta(minutes=15),
        )
        if previous:
            previous >> task
        previous = task
