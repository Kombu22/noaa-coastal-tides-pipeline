"""Comandos para mostrar una corrida de tides_pipeline en Airflow local."""

import argparse
import json
from pathlib import Path
from urllib.error import HTTPError
from urllib.parse import quote
from urllib.request import Request, urlopen
from uuid import uuid4

ROOT = Path(__file__).resolve().parents[1]
RUN_FILE = ROOT / ".demo-run-id"
DAY = "2024-01-15"
DAG = "/dags/tides_pipeline"
HOST = "http://localhost:8080"


def api(path, body=None):
    """Consulta Airflow o crea una corrida si se le pasa la configuracion."""
    data = json.dumps(body).encode() if body is not None else None
    request = Request(HOST + "/api/v2" + path, data, {"Content-Type": "application/json"})
    with urlopen(request, timeout=20) as response:
        return json.load(response)


def health():
    """Verifica los servicios que usa este DAG antes de la demo."""
    services = api("/monitor/health")
    for key in ("metadatabase", "scheduler", "dag_processor"):
        state = services[key]["status"]
        print(f"{key}: {state}")
        if state != "healthy":
            raise SystemExit("Airflow todavia no esta listo.")
    dag = api(DAG + "/details")
    if dag["is_paused"] or dag.get("has_import_errors"):
        raise SystemExit("Revisar si el DAG esta pausado o tiene errores de importacion.")
    print(f"tides_pipeline | corridas activas: {dag['active_runs_count']}")
    return dag


def demo():
    """Ejecuta el dia de prueba y guarda el ID localmente para seguir esa corrida."""
    if health()["active_runs_count"] or api(DAG + "/dagRuns?state=queued&limit=1")["total_entries"]:
        raise SystemExit("Ya hay una corrida activa. Revisala antes de iniciar otra.")
    run_id = "manual__demo_" + uuid4().hex[:12]
    run = api(DAG + "/dagRuns", {"dag_run_id": run_id, "logical_date": None,
                                "conf": {"date_utc": DAY}})
    RUN_FILE.write_text(run["dag_run_id"], encoding="utf-8")
    print(f"{DAY} UTC | {run['state']} | {HOST}{DAG}/runs/{run_id}")


def status():
    """Muestra el estado de la ultima corrida creada con make demo."""
    if not RUN_FILE.exists():
        raise SystemExit("Todavia no se ejecuto make demo.")
    run_id = quote(RUN_FILE.read_text(encoding="utf-8").strip(), safe="")
    path = DAG + "/dagRuns/" + run_id
    run = api(path)
    print(f"{run['conf']['date_utc']} UTC | {run_id} | {run['state']}")
    for task in api(path + "/taskInstances")["task_instances"]:
        print(f"{task['state'] or 'pendiente':16} {task['task_id']}")
    if run["state"] == "failed":
        raise SystemExit("Revisar los logs de la tarea que fallo.")


def bronze():
    """Cuenta los registros de los Parquet locales sin consultar las APIs."""
    from pyarrow.parquet import ParquetFile

    root = ROOT / "data/bronze"
    for name, folder in (("NOAA", root), ("Open-Meteo", root / "open_meteo")):
        files = sorted((folder / f"date_utc={DAY}").rglob("records.parquet"))
        if not files:
            raise SystemExit(f"Sin archivos de {name} para {DAY}.")
        count = 0
        for path in files:
            with ParquetFile(path) as file:
                count += file.metadata.num_rows
        print(f"{DAY} UTC | {name}: {len(files)} Parquet, {count} registros")


if __name__ == "__main__":
    commands = {"health": health, "demo": demo, "demo-status": status, "bronze": bronze}
    parser = argparse.ArgumentParser()
    parser.add_argument("command", choices=commands)
    try:
        commands[parser.parse_args().command]()
    except HTTPError as exc:
        raise SystemExit(f"Airflow respondio HTTP {exc.code}. Revisa la interfaz local.") from exc
    except OSError as exc:
        raise SystemExit(f"Error local: {exc}") from exc
