"""Regression tests for bounded weather caches; all HTTP calls are mocked."""
from datetime import datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace
from unittest import TestCase, main
from unittest.mock import Mock, patch
import tempfile

from weather_runtime.forecast import OpenMeteoForecastAdapter
from weather_runtime.models import ObservationEvidence
from weather_runtime.rules import load_rules
from weather_runtime.service import RuntimeService
from weather_runtime.sources import WeatherSourceAdapter, SourceError
from weather_runtime.storage import append_jsonl_dedup


class CacheMemoryTests(TestCase):
    def adapter(self):
        http = Mock(timeout=1)
        http.get_json.return_value = {"value": 1}
        return WeatherSourceAdapter(http=http, http_cache_ttl_s=300)

    def rule(self):
        return SimpleNamespace(source={"url": "https://example.invalid/weather"})

    def test_changing_request_windows_discard_expired_responses(self):
        adapter = self.adapter()
        for step in range(121):
            with patch("weather_runtime.sources.time.time", return_value=1000 + step * 300), patch.object(
                adapter, "_request_parts", return_value=("https://example.invalid/weather", {"window": step}, None)
            ):
                adapter._payload(self.rule())
                self.assertEqual(len(adapter._http_cache), 1)
        self.assertEqual(adapter.http.get_json.call_count, 121)

    def test_valid_response_is_reused_and_ttl_boundary_refetches(self):
        adapter = self.adapter()
        with patch("weather_runtime.sources.time.time", return_value=1000):
            first = adapter._payload(self.rule())
        with patch("weather_runtime.sources.time.time", return_value=1299):
            self.assertIs(adapter._payload(self.rule())[0], first[0])
        self.assertEqual(adapter.http.get_json.call_count, 1)
        with patch("weather_runtime.sources.time.time", return_value=1300):
            adapter._payload(self.rule())
        self.assertEqual(adapter.http.get_json.call_count, 2)

    def test_fresh_response_capacity_evicts_oldest(self):
        adapter = self.adapter()
        with patch("weather_runtime.sources._HTTP_CACHE_MAX_ENTRIES", 2):
            for step in range(3):
                with patch("weather_runtime.sources.time.time", return_value=1000 + step), patch.object(
                    adapter, "_request_parts", return_value=("https://example.invalid/weather", {"window": step}, None)
                ):
                    adapter._payload(self.rule())
            self.assertEqual(len(adapter._http_cache), 2)
            self.assertNotIn(adapter._cache_key("https://example.invalid/weather", {"window": 0}), adapter._http_cache)

    def test_failure_capacity_expiry_and_waiter_release(self):
        adapter = self.adapter()
        adapter.http.get_json.side_effect = SourceError("mock failure")
        with patch("weather_runtime.sources._HTTP_FAIL_MAX_ENTRIES", 2):
            for step in range(3):
                with patch("weather_runtime.sources.time.time", return_value=1000 + step), patch.object(
                    adapter, "_request_parts", return_value=("https://example.invalid/weather", {"window": step}, None)
                ):
                    with self.assertRaises(SourceError):
                        adapter._payload(self.rule())
                    self.assertFalse(adapter._http_inflight)
            self.assertEqual(len(adapter._http_fail), 2)
        with patch("weather_runtime.sources.time.time", return_value=1122):
            adapter._prune_http_caches()
        self.assertFalse(adapter._http_fail)

    def test_awc_confirmation_path_also_bounds_cache(self):
        adapter = self.adapter()
        adapter.http.get_json.return_value = []
        with patch("weather_runtime.sources._HTTP_CACHE_MAX_ENTRIES", 2):
            for step in range(3):
                with patch("weather_runtime.sources.time.time", return_value=1000 + step):
                    adapter._fetch_awc_metar(SimpleNamespace(source={"station_id": str(step)}))
            self.assertEqual(len(adapter._http_cache), 2)

    def test_previous_day_series_capacity_and_empty_cache_hits(self):
        adapter = self.adapter()
        from dataclasses import replace
        rule = load_rules(Path(__file__).resolve().parents[1] / "fixtures/rules.json")[0]
        with patch("weather_runtime.sources._PREVIOUS_SERIES_CACHE_MAX_ENTRIES", 2), patch.object(
            adapter, "_payload", return_value=({}, "mock://weather")
        ) as fetch, patch.object(adapter, "_evaluate", return_value=SimpleNamespace(series=[])):
            for step in range(3):
                item = replace(rule, source={**rule.source, "station_id": str(step)})
                adapter.previous_day_series(item)
            # Empty results are negative-cached with a retry TTL instead of
            # being pinned in the permanent cache.
            self.assertEqual(len(adapter._previous_series_cache), 0)
            self.assertEqual(len(adapter._previous_series_empty_at), 2)
            adapter.previous_day_series(item)
            self.assertEqual(fetch.call_count, 3)

    def test_forecast_eviction_does_not_keep_stale_dates(self):
        adapter = OpenMeteoForecastAdapter(http=Mock(), cache_ttl_s=300)
        with patch("weather_runtime.forecast.time.monotonic", return_value=1000):
            adapter.daily_forecast(station_id="unknown", local_date="2026-11-25", timezone_name="UTC")
        with patch("weather_runtime.forecast.time.monotonic", return_value=1300):
            adapter.daily_forecast(station_id="unknown", local_date="2026-11-26", timezone_name="UTC")
        self.assertEqual(list(adapter._cache), [("UNKNOWN", "2026-11-26")])

    def test_forecast_capacity(self):
        adapter = OpenMeteoForecastAdapter(http=Mock(), cache_ttl_s=300)
        with patch("weather_runtime.forecast._FORECAST_CACHE_MAX_ENTRIES", 2), patch(
            "weather_runtime.forecast.time.monotonic", return_value=1000
        ):
            for step in range(3):
                adapter.daily_forecast(station_id=str(step), local_date="2026-11-26", timezone_name="UTC")
        self.assertEqual(len(adapter._cache), 2)

    def test_rotation_resets_dedup_for_new_file(self):
        with tempfile.TemporaryDirectory() as directory:
            service = RuntimeService.__new__(RuntimeService)
            path = Path(directory) / "source.jsonl"
            service._jsonl_key_cache = {}
            append_jsonl_dedup(path, [{"id": "old"}], key_fn=lambda row: row["id"], key_cache=service._jsonl_key_cache)
            service._rotate_jsonl(path, limit_bytes=1)
            self.assertNotIn(str(path), service._jsonl_key_cache)
            self.assertTrue(path.with_name(path.name + ".old").is_file())
            count = append_jsonl_dedup(path, [{"id": "old"}, {"id": "old"}], key_fn=lambda row: row["id"], key_cache=service._jsonl_key_cache)
            self.assertEqual(count, 1)

    def test_failed_rotation_keeps_dedup_index(self):
        with tempfile.TemporaryDirectory() as directory:
            service = RuntimeService.__new__(RuntimeService)
            path = Path(directory) / "source.jsonl"
            path.write_text("data")
            service._jsonl_key_cache = {str(path): {"old"}}
            with patch.object(Path, "replace", side_effect=OSError), patch.object(Path, "unlink", side_effect=OSError):
                service._rotate_jsonl(path, limit_bytes=1)
            self.assertEqual(service._jsonl_key_cache[str(path)], {"old"})


if __name__ == "__main__":
    main()
