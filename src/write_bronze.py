"""Guarda las mareas en archivos Parquet separados por fecha, estacion y producto."""

import argparse
from datetime import date, datetime, timezone
from pathlib import Path
from tempfile import NamedTemporaryFile

import pandas as pd

from extract_noaa import PRODUCT_KEYS, STATIONS, fetch_product

BRONZE_ROOT = Path(__file__).resolve().parents[1] / "data" / "bronze"


def write_product(day: date, station_id: str, product: str) -> tuple[Path, int]:
    """Guarda los datos de NOAA y devuelve la ruta del Parquet y la cantidad de registros.

    Primero escribo en un archivo temporal para que, si falla la escritura,
    no se pierda el archivo que ya tenia para esa fecha.
    """
    rows = fetch_product(day, station_id, product)
    if not rows:
        raise RuntimeError(f"{day} / {station_id} / {product}: NOAA no devolvió filas.")

    frame = pd.DataFrame(rows)
    frame["datum"] = "MLLW"
    frame["ingested_at_utc"] = datetime.now(timezone.utc)

    folder = (
        BRONZE_ROOT
        / f"date_utc={day.isoformat()}"
        / f"station_id={station_id}"
        / f"product={product}"
    )
    folder.mkdir(parents=True, exist_ok=True)
    destination = folder / "records.parquet"

    with NamedTemporaryFile(dir=folder, suffix=".tmp", delete=False) as tmp:
        temporary_path = Path(tmp.name)

    try:
        frame.to_parquet(temporary_path, engine="pyarrow", index=False)
        temporary_path.replace(destination)
    finally:
        temporary_path.unlink(missing_ok=True)

    return destination, len(frame)


def main() -> None:
    """Recorre las estaciones y muestra cuantos registros se guardaron para el dia indicado."""
    parser = argparse.ArgumentParser(description="Guarda un día de NOAA en Bronze.")
    parser.add_argument("date", metavar="YYYY-MM-DD", help="Día UTC a procesar")
    args = parser.parse_args()

    try:
        day = date.fromisoformat(args.date)
    except ValueError:
        parser.error("La fecha debe ser válida y tener formato YYYY-MM-DD.")

    if day.isoformat() != args.date:
        parser.error("La fecha debe tener formato YYYY-MM-DD.")

    total = 0
    try:
        for station_id in STATIONS:
            for product in PRODUCT_KEYS:
                path, count = write_product(day, station_id, product)
                total += count
                print(f"{count} filas | {path.relative_to(BRONZE_ROOT)}")
    except (OSError, RuntimeError, ValueError) as exc:
        parser.exit(1, f"Error en Bronze: {exc}\n")

    print(f"Total: {total} registros guardados para {day} UTC.")


if __name__ == "__main__":
    main()
