import os
import unittest
from contextlib import redirect_stdout
from datetime import date
from io import BytesIO, StringIO
from unittest.mock import patch

from src.api_runtime import api_timeout, medir_tiempo
from src.extract_noaa import fetch_product
from src.write_weather import fetch


class RuntimeTests(unittest.TestCase):
    def test_timeout_defaults_and_invalid_values(self):
        with patch.dict(os.environ, {}, clear=True):
            self.assertEqual(api_timeout(90), 90)
            for value in ("0", "-1", "301", "3.5", "abc", ""):
                with self.subTest(value=value), self.assertRaises(ValueError):
                    os.environ["TIDES_API_TIMEOUT_SECONDS"] = value
                    api_timeout(90)

    @patch.dict(os.environ, TIDES_API_TIMEOUT_SECONDS="45")
    @patch("src.extract_noaa.urlopen")
    def test_noaa_uses_configured_timeout(self, request):
        request.return_value = BytesIO(b'{"data":[{"t":"2024-01-15 00:00"}]}')
        with redirect_stdout(StringIO()) as log:
            rows = fetch_product(date(2024, 1, 15), "9414290", "water_level")
        self.assertEqual(request.call_args.kwargs["timeout"], 45)
        self.assertEqual(len(rows), 1)
        self.assertIn("fetch_product", log.getvalue())

    @patch.dict(os.environ, TIDES_API_TIMEOUT_SECONDS="75")
    @patch("src.write_weather.urlopen", side_effect=TimeoutError)
    def test_weather_logs_time_and_propagates_timeout(self, request):
        with redirect_stdout(StringIO()) as log, self.assertRaises(TimeoutError):
            fetch(date(2024, 1, 15))
        self.assertEqual(request.call_args.kwargs["timeout"], 75)
        self.assertIn("fetch tardo", log.getvalue())

    @patch("src.api_runtime.perf_counter", side_effect=[1, 2.25])
    def test_decorator_preserves_result_and_omits_arguments(self, clock):
        @medir_tiempo
        def example(value):
            return value

        with redirect_stdout(StringIO()) as log:
            self.assertEqual(example("privado"), "privado")
        self.assertEqual(example.__name__, "example")
        self.assertEqual(log.getvalue().strip(), "example tardo 1.25 segundos")
