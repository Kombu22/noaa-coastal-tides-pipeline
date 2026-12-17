"""Consulta Open-Meteo con las coordenadas de las estaciones de NOAA."""

import argparse
import csv
import json
import math
from datetime import date, datetime, timezone
from pathlib import Path
from tempfile import NamedTemporaryFile
from urllib.parse import urlencode
from urllib.request import urlopen

if __package__:
    from .api_runtime import api_timeout, medir_tiempo
else:
    from api_runtime import api_timeout, medir_tiempo

ROOT = Path(__file__).resolve().parents[1]
SEED = ROOT / "dbt/seeds/noaa_stations.csv"
UNITS = {"temperature_2m": "°C", "pressure_msl": "hPa",
         "wind_speed_10m": "km/h", "precipitation": "mm"}


def stations():
    """Lee las estaciones del CSV y valida que haya datos y que no se repitan los ID."""
    with SEED.open(encoding="utf-8") as file:
        sites = list(csv.DictReader(file))
    if not sites or len({s["station_id"] for s in sites}) != len(sites):
        raise ValueError("Estaciones vacias o duplicadas")
    return sites


def normalize(day, sites, responses, source):
    """Recibe los datos de Open-Meteo y devuelve los registros por estacion y hora.

    Valida las coordenadas, los horarios y las unidades. Si falta un dato lo deja
    en nulo, pero si una variable no tiene datos en todo el dia, frena la carga.
    """
    times = [f"{day}T{hour:02}:00" for hour in range(24)]
    rows = []
    for index, (site, result) in enumerate(zip(sites, responses, strict=True)):
        if result.get("location_id", index) != index or result["utc_offset_seconds"] != 0:
            raise ValueError("Orden de estaciones o zona horaria inesperada")
        for key in ("latitude", "longitude"):
            if not abs(result[key] - float(site[key])) < 0.5:
                raise ValueError("Coordenadas de respuesta inesperadas")
        hourly = result["hourly"]
        if hourly["time"] != times:
            raise ValueError("Se esperaban 24 marcas horarias UTC")
        for field, unit in UNITS.items():
            values = hourly[field]
            if result["hourly_units"][field] != unit or len(values) != 24:
                raise ValueError(f"Unidad o longitud inesperada para {field}")
            if all(v is None for v in values):
                raise ValueError(f"Sin datos de {field} para {site['station_id']} el {day}")
            if any(v is not None and not math.isfinite(v) for v in values):
                raise ValueError(f"Valor invalido para {field}")
        for i, timestamp in enumerate(times):
            rows.append(dict(station_id=site["station_id"], t=timestamp, source=source,
                             latitude=result["latitude"], longitude=result["longitude"],
                             **{field: hourly[field][i] for field in UNITS}))
    return rows


@medir_tiempo
def fetch(day):
    """Consulta el clima de todas las estaciones para una fecha y devuelve los datos por hora."""
    sites = stations()
    age = (datetime.now(timezone.utc).date() - day).days
    source = "api" if age < 5 else "historical-forecast-api"
    params = {"latitude": ",".join(s["latitude"] for s in sites),
              "longitude": ",".join(s["longitude"] for s in sites),
              "start_date": day, "end_date": day, "timezone": "UTC",
              "hourly": ",".join(UNITS)}
    url = f"https://{source}.open-meteo.com/v1/forecast?{urlencode(params, safe=',')}"
    with urlopen(url, timeout=api_timeout(90)) as response:
        data = json.load(response)
    return normalize(day, sites, data if isinstance(data, list) else [data], source)


def write(day, root=ROOT / "data/bronze"):
    """Guarda los datos del clima en un Parquet y reemplaza el anterior si ya existia."""
    import pyarrow as pa
    import pyarrow.parquet as pq

    rows = fetch(day)
    folder = root / "open_meteo" / f"date_utc={day}"
    folder.mkdir(parents=True, exist_ok=True)
    destination = folder / "records.parquet"
    with NamedTemporaryFile(dir=folder, delete=False) as file:
        tmp = Path(file.name)
    try:
        pq.write_table(pa.Table.from_pylist(rows), tmp)
        tmp.replace(destination)
    finally:
        tmp.unlink(missing_ok=True)
    print(f"{len(rows)} registros horarios de Open-Meteo en {destination}")


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("day", type=date.fromisoformat)
    write(parser.parse_args().day)
