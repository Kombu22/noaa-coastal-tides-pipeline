import csv
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory

from src.refresh_stations import SEED, STATIONS, refresh


class StationTests(unittest.TestCase):
    def test_seed_matches_extractor(self):
        with SEED.open(encoding="utf-8") as file:
            rows = list(csv.DictReader(file))
        self.assertCountEqual([r["station_id"] for r in rows], STATIONS.keys())
        for row in rows:
            self.assertEqual(row["city"], STATIONS[row["station_id"]])
            self.assertTrue(-90 <= float(row["latitude"]) <= 90)
            self.assertTrue(-180 <= float(row["longitude"]) <= 180)

    def test_refresh_and_failed_update(self):
        def fetch(key):
            return [dict(id=key, name="Test", state="NY", lat=40, lng=-74)]

        with TemporaryDirectory() as directory:
            path = Path(directory) / "stations.csv"
            refresh(path, fetch)
            with path.open() as file:
                rows = list(csv.DictReader(file))
            self.assertEqual({r["station_id"]: r["coast"] for r in rows},
                             {"9414290": "Oeste", "9410170": "Oeste", "9447130": "Oeste",
                              "8518750": "Este", "8443970": "Este", "8723214": "Este"})
            original = path.read_bytes()
            for bad in ({"id": "wrong"}, {"lat": 91}, {"lng": -181}):
                with self.assertRaises(ValueError):
                    refresh(path, lambda key: [fetch(key)[0] | bad])
                self.assertEqual(path.read_bytes(), original)
