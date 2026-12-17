"""Actualiza el CSV con los datos de las estaciones de NOAA."""

import csv
import json
from pathlib import Path
from urllib.request import urlopen

if __package__:
    from .extract_noaa import STATIONS
else:
    from extract_noaa import STATIONS

BASE = "https://api.tidesandcurrents.noaa.gov/mdapi/prod/webapi/stations"
SEED = Path(__file__).resolve().parents[1] / "dbt/seeds/noaa_stations.csv"
# La costa la agregue para poder comparar las estaciones de cada lado de Estados Unidos.
COAST = {
    "9414290": "Oeste", "9410170": "Oeste", "9447130": "Oeste",
    "8518750": "Este", "8443970": "Este", "8723214": "Este",
}


def fetch_station(station_id):
    """Consulta la API de NOAA y devuelve los datos de la estacion segun su ID."""
    with urlopen(f"{BASE}/{station_id}.json", timeout=30) as response:
        return json.load(response)["stations"]


def refresh(path=SEED, fetch=fetch_station):
    """Valida los datos y las coordenadas de las estaciones antes de actualizar el CSV.

    En los tests le paso otra funcion en fetch para probar la carga sin consultar la API.
    """
    rows = []
    for station_id, city in STATIONS.items():
        station, = fetch(station_id)
        name, state = station["name"], station["state"]
        lat, lon = float(station["lat"]), float(station["lng"])
        if (station["id"] != station_id or not name or not state
                or not -90 <= lat <= 90 or not -180 <= lon <= 180):
            raise ValueError(f"Metadatos invalidos para {station_id}")
        rows.append((station_id, name, city, state, COAST[station_id], lat, lon))

    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(".tmp")
    with tmp.open("w", encoding="utf-8", newline="") as file:
        writer = csv.writer(file, lineterminator="\n")
        writer.writerow(["station_id", "station_name", "city", "state_code",
                         "coast", "latitude", "longitude"])
        writer.writerows(rows)
    tmp.replace(path)


if __name__ == "__main__":
    refresh()
    print(f"{len(STATIONS)} estaciones guardadas en {SEED}")
