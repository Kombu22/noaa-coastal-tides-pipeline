import unittest
from contextlib import redirect_stdout
from datetime import date
from io import StringIO

from src.extract_noaa import expected_timestamps, summarize


class ExpectedTimestampsTests(unittest.TestCase):
    def test_uses_six_minute_marks_for_the_entire_utc_day(self):
        day = date(2024, 1, 15)
        expected = {
            f"2024-01-15 {hour:02d}:{minute:02d}"
            for hour in range(24)
            for minute in (0, 6, 12, 18, 24, 30, 36, 42, 48, 54)
        }

        timestamps = expected_timestamps(day)

        self.assertEqual(len(timestamps), 240)
        self.assertEqual(timestamps, expected)


class SummarizeTests(unittest.TestCase):
    def test_reports_missing_duplicate_and_off_grid_marks(self):
        first = "2024-01-15 00:00"
        missing = "2024-01-15 00:06"
        off_grid = "2024-01-15 00:07"
        rows = [
            {"t": first, "v": "0.975"},
            {"t": first, "v": "0.975"},
            {"t": off_grid, "v": "0.932"},
        ]
        output = StringIO()

        with redirect_stdout(output):
            timestamps = summarize("water_level", rows, {first, missing})

        summary = output.getvalue()
        self.assertEqual(timestamps, {first})
        self.assertIn("Timestamps duplicados: 1\n", summary)
        self.assertIn("Marcas faltantes: 1\n", summary)
        self.assertIn(f"Primeras faltantes: {missing}\n", summary)
        self.assertIn("Marcas fuera de la grilla: 1\n", summary)

    def test_accepts_each_mark_of_a_complete_day(self):
        expected = expected_timestamps(date(2024, 1, 15))
        rows = [{"t": timestamp, "v": "1.015"} for timestamp in sorted(expected)]
        output = StringIO()

        with redirect_stdout(output):
            timestamps = summarize("predictions", rows, expected)

        summary = output.getvalue()
        self.assertEqual(timestamps, expected)
        self.assertIn("predictions: 240 registros\n", summary)
        self.assertIn("Timestamps duplicados: 0\n", summary)
        self.assertIn("Marcas faltantes: 0\n", summary)
        self.assertIn("Marcas fuera de la grilla: 0\n", summary)
