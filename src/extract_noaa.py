"""Consulta las mareas de NOAA y compara los horarios de las dos series."""

import argparse
import json
from datetime import date, datetime, time, timedelta
from urllib.error import HTTPError, URLError
from urllib.parse import urlencode
from urllib.request import urlopen

if __package__:
    from .api_runtime import api_timeout, medir_tiempo
else:
    from api_runtime import api_timeout, medir_tiempo

ENDPOINT = "https://api.tidesandcurrents.noaa.gov/api/prod/datagetter"
STATIONS = {
    "9414290": "San Francisco",
    "8518750": "Nueva York",
    "9410170": "San Diego",
    "9447130": "Seattle",
    "8443970": "Boston",
    "8723214": "Miami",
}
PRODUCT_KEYS = {
    "water_level": "data",
    "predictions": "predictions",
}


@medir_tiempo
def fetch_product(day: date, station_id: str, product: str) -> list[dict]:
    """Consulta la API de NOAA para una estacion y una fecha determinada.

    Segun el producto, devuelve las alturas observadas o las predicciones en metros.
    Si falla la consulta, el error indica la fecha, la estacion y el producto.
    """
    noaa_day = day.strftime("%Y%m%d")
    params = {
        "station": station_id,
        "product": product,
        "begin_date": noaa_day,
        "end_date": noaa_day,
        "time_zone": "gmt",
        "units": "metric",
        "datum": "MLLW",
        "format": "json",
        "application": "noaa-coastal-tides-pipeline",
    }

    if product == "predictions":
        params["interval"] = "6"

    context = f"{day} / estación {station_id} / {product}"
    url = f"{ENDPOINT}?{urlencode(params)}"

    try:
        with urlopen(url, timeout=api_timeout(30)) as response:
            payload = json.load(response)
    except HTTPError as exc:
        detail = exc.read().decode("utf-8", errors="replace").strip()
        raise RuntimeError(f"{context}: HTTP {exc.code}. {detail}") from exc
    except (URLError, TimeoutError, ValueError) as exc:
        raise RuntimeError(f"{context}: {exc}") from exc

    if not isinstance(payload, dict):
        raise RuntimeError(f"{context}: se esperaba un objeto JSON.")

    if "error" in payload:
        raise RuntimeError(f"{context}: NOAA devolvió {payload['error']}")

    rows = payload.get(PRODUCT_KEYS[product])
    if not isinstance(rows, list):
        raise RuntimeError(f"{context}: falta la lista de registros.")

    for row in rows:
        if not isinstance(row, dict) or not isinstance(row.get("t"), str):
            raise RuntimeError(f"{context}: hay un registro sin timestamp válido.")

    return rows


def expected_timestamps(day: date) -> set[str]:
    """Genera los 240 horarios del dia UTC, uno cada 6 minutos."""
    midnight = datetime.combine(day, time.min)
    return {
        (midnight + timedelta(minutes=minute)).strftime("%Y-%m-%d %H:%M")
        for minute in range(0, 24 * 60, 6)
    }


def summarize(product: str, rows: list[dict], expected: set[str]) -> set[str]:
    """Muestra los horarios faltantes, repetidos o fuera de la grilla y devuelve los validos."""
    timestamps = {row["t"] for row in rows}
    missing = expected - timestamps
    outside_grid = timestamps - expected

    print(f"\n{product}: {len(rows)} registros")
    for row in rows[:3]:
        print(f"  {row['t']} UTC | altura: {row.get('v')} m")

    print(f"  Timestamps duplicados: {len(rows) - len(timestamps)}")
    print(f"  Marcas faltantes: {len(missing)}")
    if missing:
        print(f"  Primeras faltantes: {', '.join(sorted(missing)[:3])}")
    print(f"  Marcas fuera de la grilla: {len(outside_grid)}")

    return timestamps & expected


def main() -> None:
    """Compara los horarios de las observaciones y predicciones de una estacion."""
    parser = argparse.ArgumentParser(description="Consulta mareas diarias de NOAA.")
    parser.add_argument("date", metavar="YYYY-MM-DD", help="Día UTC a consultar")
    parser.add_argument("station_id", choices=STATIONS, help="Estación NOAA")
    args = parser.parse_args()

    try:
        day = date.fromisoformat(args.date)
        if day.isoformat() != args.date:
            raise ValueError
    except ValueError:
        parser.error("La fecha debe ser válida y tener formato YYYY-MM-DD.")

    try:
        observed = fetch_product(day, args.station_id, "water_level")
        predicted = fetch_product(day, args.station_id, "predictions")
    except RuntimeError as exc:
        parser.exit(1, f"Error: {exc}\n")

    print(f"{day} UTC | {STATIONS[args.station_id]} ({args.station_id}) | MLLW")
    expected = expected_timestamps(day)
    print(f"Grilla esperada: {len(expected)} marcas")
    print(f"Desde {min(expected)} hasta {max(expected)} UTC")
    observed_times = summarize("water_level", observed, expected)
    predicted_times = summarize("predictions", predicted, expected)

    print(f"\nRegistros recibidos: {len(observed) + len(predicted)}")
    print(f"Timestamps compartidos: {len(observed_times & predicted_times)}")
    print(f"Solo en observaciones: {len(observed_times - predicted_times)}")
    print(f"Solo en predicciones: {len(predicted_times - observed_times)}")


if __name__ == "__main__":
    main()
