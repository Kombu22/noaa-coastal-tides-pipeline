from datetime import date, datetime, timezone
from pathlib import Path
from subprocess import run
from sys import executable

from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.sdk import dag, get_current_context, task
from cosmos import DbtTaskGroup, ExecutionConfig, ProfileConfig, ProjectConfig, RenderConfig
from cosmos.constants import InvocationMode

SCRIPTS = Path("/opt/airflow/src")
DBT_PROJECT = Path("/opt/airflow/dbt")
DBT_EXECUTABLE = "/opt/dbt_venv/bin/dbt"


@dag(
    schedule=None,
    start_date=datetime(2026, 1, 1, tzinfo=timezone.utc),
    catchup=False,
    tags=["tides"],
)
def tides_pipeline():
    @task
    def extraer_a_bronze() -> str:
        config = get_current_context()["dag_run"].conf or {}
        date_utc = config.get("date_utc")
        try:
            day = date.fromisoformat(date_utc)
        except (TypeError, ValueError) as exc:
            raise ValueError("Indicá date_utc en formato YYYY-MM-DD.") from exc
        if day.isoformat() != date_utc:
            raise ValueError("Indicá date_utc en formato YYYY-MM-DD.")

        run([executable, str(SCRIPTS / "write_bronze.py"), date_utc], check=True)
        return date_utc

    @task
    def cargar_warehouse(date_utc: str) -> None:
        run(
            [executable, str(SCRIPTS / "load_warehouse.py"), date_utc, "--direct"],
            check=True,
        )

    start = EmptyOperator(task_id="start")
    transform = DbtTaskGroup(
        group_id="transform",
        project_config=ProjectConfig(DBT_PROJECT),
        profile_config=ProfileConfig(
            profile_name="tides",
            target_name="dev",
            profiles_yml_filepath=DBT_PROJECT / "profiles.yml",
        ),
        execution_config=ExecutionConfig(dbt_executable_path=DBT_EXECUTABLE),
        operator_args={"install_deps": False},
        render_config=RenderConfig(
            select=["+gold_noaa_tides_daily"],
            dbt_executable_path=DBT_EXECUTABLE,
            invocation_mode=InvocationMode.SUBPROCESS,
            dbt_deps=False,
        ),
    )
    end = EmptyOperator(task_id="end")

    day = extraer_a_bronze()
    load = cargar_warehouse(day)
    start >> day
    load >> transform >> end


tides_pipeline()
