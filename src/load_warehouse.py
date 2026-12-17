"""Carga los datos de los archivos Parquet en PostgreSQL o Redshift."""

import argparse
import csv
import io
import json
import os
import re
import subprocess
from collections.abc import Iterator
from datetime import date, datetime, timezone

from pyarrow.parquet import ParquetFile

from extract_noaa import PRODUCT_KEYS, STATIONS
from write_bronze import BRONZE_ROOT

CREATE_BATCH_SQL = """\
CREATE SCHEMA IF NOT EXISTS raw;

CREATE TABLE IF NOT EXISTS raw.{table} (
    station_id text NOT NULL,
    product text NOT NULL,
    timestamp_utc timestamptz NOT NULL,
    payload jsonb NOT NULL,
    PRIMARY KEY (station_id, product, timestamp_utc)
);

CREATE TEMP TABLE ingest_batch (
    LIKE raw.{table} INCLUDING ALL
) ON COMMIT DROP;
"""

COPY_SQL = """\
COPY ingest_batch (station_id, product, timestamp_utc, payload)
FROM STDIN WITH (FORMAT csv);
"""

MERGE_SQL = """\
INSERT INTO raw.{table} (station_id, product, timestamp_utc, payload)
SELECT station_id, product, timestamp_utc, payload
FROM ingest_batch
ON CONFLICT (station_id, product, timestamp_utc)
DO UPDATE SET payload = EXCLUDED.payload;
"""


def bronze_rows(day: date) -> Iterator[tuple[str, str, str, str]]:
    """Lee los archivos de mareas de una fecha y devuelve los registros para la carga.

    Valida que cada estacion tenga datos de los dos productos y que los horarios
    correspondan al dia que se esta procesando.
    """
    for station_id in STATIONS:
        for product in PRODUCT_KEYS:
            path = (
                BRONZE_ROOT
                / f"date_utc={day.isoformat()}"
                / f"station_id={station_id}"
                / f"product={product}"
                / "records.parquet"
            )
            if not path.is_file():
                raise ValueError(f"Falta el Parquet: {path}")

            with ParquetFile(path) as parquet:
                rows = parquet.read().to_pylist()

            if not rows:
                raise ValueError(f"El Parquet está vacío: {path}")

            for row in rows:
                timestamp = datetime.strptime(row["t"], "%Y-%m-%d %H:%M")
                if timestamp.date() != day:
                    raise ValueError(f"Timestamp fuera del día solicitado: {row['t']} en {path}")

                timestamp_utc = timestamp.replace(tzinfo=timezone.utc)
                payload = {**row, "ingested_at_utc": row["ingested_at_utc"].isoformat()}
                yield station_id, product, timestamp_utc.isoformat(), json.dumps(payload)


def weather_rows(day: date):
    """Valida que haya un registro de clima por estacion y hora y devuelve los datos para la carga."""
    path = BRONZE_ROOT / "open_meteo" / f"date_utc={day}" / "records.parquet"
    expected = {(station, f"{day}T{hour:02}:00") for station in STATIONS for hour in range(24)}
    with ParquetFile(path) as parquet:
        for row in parquet.read().to_pylist():
            key = (row["station_id"], row["t"])
            if key not in expected:
                raise ValueError(f"Clave meteorologica duplicada o inesperada: {key}")
            expected.remove(key)
            stamp = datetime.fromisoformat(row["t"]).replace(tzinfo=timezone.utc)
            yield row["station_id"], "hourly", stamp.isoformat(), json.dumps(row, allow_nan=False)
    if expected:
        raise ValueError(f"Faltan {len(expected)} horas meteorologicas")


def prepare_batch(day: date, weather=False) -> tuple[str, int]:
    """Arma el CSV para el COPY de PostgreSQL y devuelve el contenido y la cantidad de registros."""
    buffer = io.StringIO()
    writer = csv.writer(buffer, lineterminator="\n")
    count = 0
    for row in (weather_rows(day) if weather else bronze_rows(day)):
        writer.writerow(row)
        count += 1
    return buffer.getvalue(), count


def load_day(day: date, weather=False) -> int:
    """Carga los datos del dia en PostgreSQL y devuelve la cantidad de registros procesados."""
    import psycopg

    table = "open_meteo" if weather else "noaa_tides"
    batch, count = prepare_batch(day, weather)
    with psycopg.connect(
        host="warehouse",
        dbname="tides",
        user="tides",
        password=os.environ["WAREHOUSE_PASSWORD"],
        connect_timeout=10,
    ) as connection:
        with connection.cursor() as cursor:
            cursor.execute(CREATE_BATCH_SQL.format(table=table))
            with cursor.copy(COPY_SQL) as copy:
                copy.write(batch.encode("utf-8"))
            cursor.execute(MERGE_SQL.format(table=table))
    return count


def load_redshift_day(day: date, weather=False) -> int:
    """Carga los datos en Redshift y devuelve la cantidad de registros procesados.

    Si vuelvo a correr el mismo dia, el MERGE actualiza los registros que ya existen.
    Para identificarlos uso la estacion, el producto y la fecha con la hora en UTC.
    """
    import redshift_connector

    schema = os.environ["REDSHIFT_SCHEMA"]
    if not re.fullmatch(r"[a-zA-Z0-9_]+", schema):
        raise ValueError("REDSHIFT_SCHEMA debe contener solo letras, números o guiones bajos.")
    name = "open_meteo" if weather else "noaa_tides"
    table = f'"{schema}".{name}'
    rows = list(weather_rows(day) if weather else bronze_rows(day))
    if len({row[:3] for row in rows}) != len(rows):
        raise ValueError(f"Hay claves duplicadas en Bronze para {day}.")

    with redshift_connector.connect(
        host=os.environ["REDSHIFT_HOST"],
        port=int(os.environ.get("REDSHIFT_PORT", "5439")),
        database=os.environ["REDSHIFT_DB"],
        user=os.environ["REDSHIFT_USER"],
        password=os.environ["REDSHIFT_PASSWORD"],
        ssl=True,
        sslmode="verify-full",
        timeout=10,
    ) as connection:
        with connection.cursor() as cursor:
            cursor.execute(f"""
                CREATE TABLE IF NOT EXISTS {table} (
                    station_id VARCHAR(16) NOT NULL,
                    product VARCHAR(32) NOT NULL,
                    timestamp_utc TIMESTAMPTZ NOT NULL,
                    payload SUPER NOT NULL
                )
            """)
            cursor.execute("""
                CREATE TEMP TABLE ingest_batch_text (
                    station_id VARCHAR(16), product VARCHAR(32),
                    timestamp_utc VARCHAR(40), payload VARCHAR(65535)
                )
            """)
            for offset in range(0, len(rows), 100):
                batch = rows[offset : offset + 100]
                placeholders = ", ".join(["(%s, %s, %s, %s)"] * len(batch))
                cursor.execute(
                    "INSERT INTO ingest_batch_text (station_id, product, timestamp_utc, payload) "
                    f"VALUES {placeholders}",
                    tuple(value for row in batch for value in row),
                )
            cursor.execute("""
                CREATE TEMP TABLE ingest_batch AS
                SELECT station_id, product, CAST(timestamp_utc AS TIMESTAMPTZ) AS timestamp_utc,
                       JSON_PARSE(payload) AS payload
                FROM ingest_batch_text
            """)
            cursor.execute(f"""
                MERGE INTO {table}
                USING ingest_batch AS batch
                ON {name}.station_id = batch.station_id
                   AND {name}.product = batch.product
                   AND {name}.timestamp_utc = batch.timestamp_utc
                WHEN MATCHED THEN UPDATE SET payload = batch.payload
                WHEN NOT MATCHED THEN
                    INSERT (station_id, product, timestamp_utc, payload)
                    VALUES (batch.station_id, batch.product, batch.timestamp_utc, batch.payload)
            """)
        connection.commit()
    return len(rows)


def main() -> None:
    """Carga las mareas o el clima de la fecha indicada en la base seleccionada."""
    parser = argparse.ArgumentParser(description="Carga un día de Bronze en PostgreSQL.")
    parser.add_argument("date", metavar="YYYY-MM-DD", type=date.fromisoformat)
    parser.add_argument("--weather", action="store_true")
    parser.add_argument("--target", choices=("dev", "redshift"), default="dev")
    parser.add_argument(
        "--direct",
        action="store_true",
        help="Conecta al servicio warehouse desde la red de Docker.",
    )
    args = parser.parse_args()

    if args.target == "redshift":
        count = load_redshift_day(args.date, args.weather)
        print(f"{count} registros procesados en Redshift para {args.date} UTC.")
        return

    if args.direct:
        count = load_day(args.date, args.weather)
        print(f"{count} registros procesados para {args.date} UTC.")
        return

    try:
        table = "open_meteo" if args.weather else "noaa_tides"
        batch, count = prepare_batch(args.date, args.weather)
        sql = (
            "BEGIN;\n" + CREATE_BATCH_SQL.format(table=table) + COPY_SQL + batch + "\\.\n"
            + MERGE_SQL.format(table=table) + "COMMIT;\n"
        )
        subprocess.run(
            [
                "docker", "compose", "exec", "-T", "warehouse",
                "psql", "-X", "-v", "ON_ERROR_STOP=1", "-U", "tides", "-d", "tides",
            ],
            cwd=BRONZE_ROOT.parents[1],
            input=sql.encode("utf-8"),
            check=True,
        )
    except (OSError, ValueError, subprocess.CalledProcessError) as exc:
        parser.exit(1, f"Error al cargar el warehouse: {exc}\n")

    print(f"{count} registros procesados para {args.date} UTC.")


if __name__ == "__main__":
    main()
