"""Prueba el cruce de mareas y clima en SQLite adaptando la fecha UTC del modelo de dbt."""
import sqlite3
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]


class GoldWeatherTests(unittest.TestCase):
    def setUp(self):
        db = sqlite3.connect(":memory:")
        self.addCleanup(db.close)
        self.db = db
        db.row_factory = sqlite3.Row
        db.executescript("""
            create table dim_stations(station_id, city, coast);
            insert into dim_stations values ('a','Boston','Este'), ('b','Seattle','Oeste');
            create table gold_noaa_tides_daily(station_id, date_utc, expected_count,
                observed_count, predicted_count, paired_count, coverage_pct,
                mean_deviation_m, mean_absolute_deviation_m);
            insert into gold_noaa_tides_daily values
                ('a','2026-12-01',240,240,240,240,100,0.1,0.2),
                ('a','2026-12-02',240,240,240,240,100,0.2,0.4),
                ('b','2026-12-01',240,237,240,237,98.75,0.1,0.3);
            create table silver_weather_hourly(station_id, timestamp_utc, temperature_c,
                pressure_msl_hpa, wind_speed_kmh, precipitation_mm);
        """)
        db.executemany("insert into silver_weather_hourly values (?,?,?,?,?,?)", [
            ('a', f'2026-12-0{day}T{h:02}:00+00:00', 15, 1010-day, day*10, 0.5)
            for day in (1, 2) for h in range(24)])
        sql = (ROOT / 'dbt/models/gold/gold_tides_weather_daily.sql').read_text()
        for name in ('dim_stations', 'silver_weather_hourly', 'gold_noaa_tides_daily'):
            sql = sql.replace("{{ ref('" + name + "') }}", name)
        sql = sql.replace("(timestamp_utc at time zone 'UTC')::date", "date(timestamp_utc)")
        db.execute('create view gold_tides_weather_daily as ' + sql)

    def test_preserves_station_days_without_multiplying_tides(self):
        rows = self.db.execute('select * from gold_tides_weather_daily order by 1, 2').fetchall()
        self.assertEqual(len(rows), 3)
        self.assertEqual(rows[0]['total_precipitation_mm'], 12)
        self.assertEqual(rows[1]['mean_wind_kmh'], 20)
        self.assertEqual(rows[2]['paired_count'], 237)
        self.assertEqual(rows[2]['weather_hours'], 0)
        self.assertIsNone(rows[2]['mean_temperature_c'])

    def test_incomplete_precipitation_is_not_zero(self):
        self.db.execute('update silver_weather_hourly set precipitation_mm=null where rowid=1')
        row = self.db.execute("select * from gold_tides_weather_daily where station_id='a' order by date_utc").fetchone()
        self.assertEqual(row['complete_weather_hours'], 23)
        self.assertIsNone(row['total_precipitation_mm'])
        self.assertEqual(row['mean_wind_kmh'], 10)

    def test_comparison_by_station(self):
        sql = (ROOT / 'sql/analisis_mareas_clima.sql').read_text().split(';')[1]
        rows = self.db.execute(sql.replace("date '", "'")).fetchall()
        self.assertEqual(len(rows), 2)
        self.assertEqual(rows[1]['desvio_sobre_media_cm'], 40)
        self.assertEqual(rows[0]['desvio_sobre_media_cm'], 20)
