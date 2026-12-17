"""DAG que procesa diariamente las mareas y el clima de las estaciones."""

from datetime import date, datetime, timedelta, timezone
from os import environ, getenv
from pathlib import Path
from subprocess import run
from sys import executable

from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.timetables.interval import CronDataIntervalTimetable
from airflow.sdk import Variable, dag, get_current_context, task
from cosmos import DbtTaskGroup, ExecutionConfig, ProfileConfig, ProjectConfig, RenderConfig
from cosmos.constants import InvocationMode

SCRIPTS = Path("/opt/airflow/src")
DBT_PROJECT = Path("/opt/airflow/dbt")
DBT_EXECUTABLE = "/opt/dbt_venv/bin/dbt"
WAREHOUSE_TARGET = getenv("TIDES_WAREHOUSE_TARGET", "dev")


def ejecutar_extraccion(script, date_utc, variable, default):
    """Lee el timeout al ejecutar la tarea y se lo pasa solo al script de esa fuente."""
    timeout = Variable.get(variable, default=str(default))
    run(
        [executable, str(SCRIPTS / script), date_utc],
        env={**environ, "TIDES_API_TIMEOUT_SECONDS": str(timeout)},
        check=True,
    )


@dag(
    schedule=CronDataIntervalTimetable("0 0 * * *", timezone="UTC"),
    start_date=datetime(2026, 1, 1, tzinfo=timezone.utc),
    catchup=False,
    tags=["tides"],
    **({"max_active_runs": 1, "max_active_tasks": 1} if WAREHOUSE_TARGET == "redshift" else {}),
)
def tides_pipeline():
    """Procesa las dos fuentes y corre dbt una vez que terminan las cargas."""

    @task
    def resolver_fecha() -> str:
        """Usa la fecha que se pasa a mano o el inicio del intervalo de Airflow en UTC."""
        context = get_current_context()
        config = context["dag_run"].conf or {}

        if "date_utc" in config:
            date_utc = config["date_utc"]
        else:
            interval_start = context.get("data_interval_start")
            if interval_start is None:
                raise ValueError("Indicá date_utc en formato YYYY-MM-DD.")
            date_utc = interval_start.astimezone(timezone.utc).date().isoformat()

        print(f"Procesando día UTC: {date_utc}")

        try:
            day = date.fromisoformat(date_utc)
        except (TypeError, ValueError) as exc:
            raise ValueError("Indicá date_utc en formato YYYY-MM-DD.") from exc
        if day.isoformat() != date_utc:
            raise ValueError("Indicá date_utc en formato YYYY-MM-DD.")

        return date_utc

    @task
    def extraer_a_bronze(date_utc: str) -> str:
        """Guarda las mareas en Bronze y devuelve la fecha para la carga."""
        ejecutar_extraccion("write_bronze.py", date_utc, "noaa_timeout_seconds", 30)
        return date_utc

    @task(retries=2, retry_delay=timedelta(minutes=2))
    def extraer_clima(date_utc: str) -> str:
        """Guarda los datos del clima en Bronze y devuelve la fecha para la carga."""
        ejecutar_extraccion("write_weather.py", date_utc, "weather_timeout_seconds", 90)
        return date_utc

    @task
    def cargar_warehouse(date_utc: str, weather: bool = False) -> None:
        """Carga las mareas o el clima en la base configurada para el DAG."""
        run(
            [
                executable, str(SCRIPTS / "load_warehouse.py"), date_utc,
                "--direct", "--target", WAREHOUSE_TARGET,
                *(["--weather"] if weather else []),
            ],
            check=True,
        )

    start = EmptyOperator(task_id="start")

    def dbt_group(group_id, model):
        """Agrupa los modelos de dbt y sus tests para ejecutarlos desde Airflow."""
        return DbtTaskGroup(
            group_id=group_id,
            project_config=ProjectConfig(DBT_PROJECT),
            profile_config=ProfileConfig(
                profile_name="tides",
                target_name=WAREHOUSE_TARGET,
                profiles_yml_filepath=DBT_PROJECT / "profiles.yml",
            ),
            execution_config=ExecutionConfig(dbt_executable_path=DBT_EXECUTABLE),
            operator_args={
                "install_deps": False,
                **({"retries": 1, "retry_delay": timedelta(seconds=30)}
                   if WAREHOUSE_TARGET == "redshift" else {}),
            },
            render_config=RenderConfig(
                select=[model],
                dbt_executable_path=DBT_EXECUTABLE,
                invocation_mode=InvocationMode.SUBPROCESS,
                dbt_deps=False,
            ),
        )

    end = EmptyOperator(task_id="end")

    day = resolver_fecha()
    load = cargar_warehouse(extraer_a_bronze(day))
    weather = cargar_warehouse.override(task_id="cargar_clima")(extraer_clima(day), weather=True)
    start >> day
    [load, weather] >> dbt_group("transform", "+gold_tides_weather_daily") >> end


tides_pipeline()
