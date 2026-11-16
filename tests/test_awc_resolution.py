import unittest
from datetime import datetime, timezone

from weather_runtime.discovery import discover_rules
from weather_runtime.markets import awc_metar_from_url, station_from_resolution_url
from weather_runtime.models import WeatherMarket
from weather_runtime.rules import apply_rounding, parse_rule
from weather_runtime.sources import WeatherSourceAdapter


DESCRIPTION = (
    "The qualifying value is the highest temperature reported in the hourly "
    "temperature remark of any routine (METAR) observation. "
    "A value ending in exactly half rounded up to the next higher whole degree."
)


def markets(city, station, unit="C"):
    slug = f"highest-temperature-in-{city}-on-november-7-2026"
    source = (
        f"https://aviationweather.gov/api/data/metar?ids={station}&format=raw"
        "&date=2026-11-08T03:00:00Z&hours=30"
    )
    labels = [f"8°{unit} or below", f"9°{unit}", f"10°{unit}", f"11°{unit} or higher"]
    return [
        WeatherMarket(
            market_id=f"{slug}-{index}", event_group_id=slug, slug=slug,
            question=f"Will the highest temperature in {city} be {label} on November 7?",
            outcome=label, resolution_source=source,
            raw={"description": DESCRIPTION},
        )
        for index, label in enumerate(labels)
    ]


class AWCResolutionTest(unittest.TestCase):
    def test_resolution_source_mapping(self):
        source = markets("london", "EGLC")[0].resolution_source
        self.assertEqual(awc_metar_from_url(source)["station_id"], "EGLC")
        self.assertEqual(station_from_resolution_url(source), "EGLC")
        self.assertEqual(awc_metar_from_url(source.replace("EGLC", "EGLC,EGLL")), {})

    def test_discovery_uses_awc_and_denver_timezone(self):
        result = discover_rules(markets("denver", "KDEN"))
        self.assertEqual(result["summary"]["auto_approved"], 1)
        rule = parse_rule(result["generated_rules"][0])
        self.assertEqual(rule.source["provider"], "AWC")
        self.assertEqual(rule.source["station_id"], "KDEN")
        self.assertEqual(rule.timezone, "America/Denver")
        self.assertEqual(rule.rounding, "whole_degree_half_toward_positive")

    def test_rounding_negative_half_toward_positive(self):
        self.assertEqual(apply_rounding(-8.5, "whole_degree_half_toward_positive"), -8)
        self.assertEqual(apply_rounding(-8.6, "whole_degree_half_toward_positive"), -9)
        self.assertEqual(apply_rounding(16.5, "whole_degree_half_toward_positive"), 17)

    def test_fahrenheit_conversion_from_negative_t_remark(self):
        rule = parse_rule(discover_rules(markets("atlanta", "KATL", "F"))["generated_rules"][0])
        adapter = WeatherSourceAdapter()
        payload = adapter._normalize_payload(rule, [{
            "icaoId": "KATL", "obsTime": "2026-11-07T10:00:00Z",
            "rawOb": "METAR KATL 070950Z 00000KT M23/M25 A3000 RMK T12251250",
        }])
        values = adapter._iter_values(rule, payload)
        self.assertEqual(len(values), 1)
        self.assertEqual(values[0][1], -8.5)
        self.assertEqual(apply_rounding(values[0][1], rule.rounding), -8)

    def test_raw_metar_resolution_and_future_anchor(self):
        rule = parse_rule(discover_rules(markets("london", "EGLC"))["generated_rules"][0])
        rows = [
            {"icaoId": "EGLC", "obsTime": "2026-11-07T11:00:00Z", "receiptTime": "2026-11-07T11:05:00Z", "metarType": "METAR", "rawOb": "METAR EGLC 071050Z 00000KT 10/06 Q1022 RMK T01000060"},
            {"icaoId": "EGLC", "obsTime": "2026-11-07T11:00:00Z", "receiptTime": "2026-11-07T11:10:00Z", "metarType": "METAR", "rawOb": "METAR COR EGLC 071050Z 00000KT 10/06 Q1022 RMK T01050060"},
            {"icaoId": "EGLC", "obsTime": "2026-11-07T15:00:00Z", "receiptTime": "2026-11-07T15:05:00Z", "metarType": "SPECI", "rawOb": "SPECI EGLC 071450Z 00000KT 16/06 Q1022 RMK T01600060"},
            {"icaoId": "EGLC", "obsTime": "2026-11-07T16:00:00Z", "receiptTime": "2026-11-07T16:05:00Z", "metarType": "METAR", "rawOb": "EGLC 071550Z 00000KT 11/06 Q1022"},
            {"icaoId": "EGLC", "obsTime": "2026-11-08T00:00:00Z", "receiptTime": "2026-11-08T00:05:00Z", "metarType": "METAR", "rawOb": "EGLC 072350Z 00000KT 09/06 Q1022"},
            {"icaoId": "EGLC", "obsTime": "2026-11-08T01:00:00Z", "receiptTime": "2026-11-08T01:05:00Z", "metarType": "METAR", "rawOb": "EGLC 080050Z 00000KT 09/06 Q1022"},
        ]

        class FakeHTTP:
            def get_json(self, url, *, params=None, headers=None):
                self.url, self.params = url, params
                return rows

        http = FakeHTTP()
        adapter = WeatherSourceAdapter(http=http, http_cache_ttl_s=0)
        now = datetime(2026, 11, 8, 2, tzinfo=timezone.utc)
        evidence = adapter.poll(rule, now=now)
        self.assertEqual(evidence.status, "final")
        self.assertEqual(evidence.value, 11)
        self.assertEqual(len(evidence.series), 3)
        self.assertEqual(http.url, "https://aviationweather.gov/api/data/metar")
        self.assertEqual(http.params["format"], "json")
        self.assertEqual(http.params["date"], "2026-11-08T01:55:00Z")


if __name__ == "__main__":
    unittest.main()
