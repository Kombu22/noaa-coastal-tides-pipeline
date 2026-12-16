import unittest
from datetime import date

from src.write_weather import UNITS, normalize, stations


class WeatherTests(unittest.TestCase):
    day = date(2024, 1, 15)

    def setUp(self):
        self.sites = stations()
        self.results = []
        for site in self.sites:
            hourly = {field: [1.0] * 24 for field in UNITS}
            hourly["time"] = [f"{self.day}T{hour:02}:00" for hour in range(24)]
            self.results.append(dict(latitude=float(site["latitude"]),
                                     longitude=float(site["longitude"]),
                                     utc_offset_seconds=0, hourly_units=UNITS.copy(),
                                     hourly=hourly))

    def rows(self):
        return normalize(self.day, self.sites, self.results, "historical-forecast-api")

    def test_station_hour_keys_and_missing_value(self):
        self.results[0]["hourly"]["precipitation"][0] = None
        rows = self.rows()
        self.assertIsNone(rows[0]["precipitation"])
        self.assertEqual(len(rows), 144)
        self.assertEqual(len({(r["station_id"], r["t"]) for r in rows}), 144)

    def test_rejects_reordered_locations(self):
        self.results.reverse()
        with self.assertRaises(ValueError):
            self.rows()

    def test_rejects_missing_hour(self):
        self.results[0]["hourly"]["time"].pop()
        with self.assertRaises(ValueError):
            self.rows()

    def test_rejects_wrong_wind_unit(self):
        self.results[0]["hourly_units"]["wind_speed_10m"] = "mph"
        with self.assertRaises(ValueError):
            self.rows()
