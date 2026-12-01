import argparse
import csv
import io
import json
import subprocess
from datetime import date, datetime, timezone

from pyarrow.parquet import ParquetFile

from extract_noaa import PRODUCT_KEYS, STATIONS
from write_bronze import BRONZE_ROOT

LOAD_SQL = """\
BEGIN;
CREATE SCHEMA IF NOT EXISTS raw;

CREATE TABLE IF NOT EXISTS raw.noaa_tides (
    station_id text NOT NULL,
    product text NOT NULL,
    timestamp_utc timestamptz NOT NULL,
    payload jsonb NOT NULL,
    PRIMARY KEY (station_id, product, timestamp_utc)
);

CREATE TEMP TABLE noaa_batch (
    LIKE raw.noaa_tides INCLUDING ALL
) ON COMMIT DROP;

COPY noaa_batch (station_id, product, timestamp_utc, payload)
FROM STDIN WITH (FORMAT csv);
"""

MERGE_SQL = """\
INSERT INTO raw.noaa_tides (station_id, product, timestamp_utc, payload)
SELECT station_id, product, timestamp_utc, payload
FROM noaa_batch
ON CONFLICT (station_id, product, timestamp_utc)
DO UPDATE SET payload = EXCLUDED.payload;
COMMIT;
"""


def prepare_batch(day: date) -> tuple[str, int]:
    buffer = io.StringIO()
    writer = csv.writer(buffer, lineterminator="\n")
    count = 0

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
                writer.writerow(
                    (station_id, product, timestamp_utc.isoformat(), json.dumps(payload))
                )
                count += 1

    return buffer.getvalue(), count


def main() -> None:
    parser = argparse.ArgumentParser(description="Carga un día de Bronze en PostgreSQL.")
    parser.add_argument("date", metavar="YYYY-MM-DD", type=date.fromisoformat)
    args = parser.parse_args()

    try:
        batch, count = prepare_batch(args.date)
        sql = LOAD_SQL + batch + "\\.\n" + MERGE_SQL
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