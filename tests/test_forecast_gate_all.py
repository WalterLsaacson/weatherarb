from __future__ import annotations

import json
import os
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock, patch

from weather_runtime.env import trading_config
from weather_runtime.forecast_gate import assess_forecast_gate
from weather_runtime.service import RuntimeService


ROOT = Path(__file__).resolve().parents[1]


def signal(*, metric: str = "daily_min", value: float = 72.0) -> dict:
    return {
        "event_group_id": "lowest-temperature-in-miami-on-november-7-2026",
        "market_id": "market-1",
        "target_outcome": "72-73°F",
        "trade_side": "YES",
        "order_side": "BUY",
        "status": "opportunity",
        "reason": "source_final_winner_yes",
        "book_token_id": "yes-token",
        "rule": {
            "metric": metric,
            "unit": "F",
            "timezone": "America/New_York",
            "observation_start": "2026-11-07T00:00:00",
            "source": {"station_id": "KMIA"},
        },
        "observation": {
            "status": "final",
            "value": value,
            "unit": "F",
            "source_timestamp": "2026-11-08T04:53:00+00:00",
            "evidence_hash": "test-source",
        },
        "economics": {"min_order_size": 5, "tick_size": 0.001},
    }


def daily_forecast(*, minimum: float = 22.9, maximum: float = 29.0,
                   first_class: str = "cloudy", second_class: str = "cloudy",
                   status: str = "ok") -> dict:
    return {
        "provider": "open-meteo",
        "status": status,
        "error": "" if status == "ok" else "provider unavailable",
        "fetched_at": "2026-11-08T03:00:00+00:00",
        "forecast_weather_class_first_day": first_class,
        "forecast_weather_class_second_day": second_class,
        "first_day": {"date": "2026-11-06", "weather_class": first_class},
        "second_day": {
            "date": "2026-11-07", "weather_class": second_class,
            "temperature_min": minimum, "temperature_max": maximum,
        },
    }


def fahrenheit_buckets(row: dict) -> dict:
    row["rule"]["rounding"] = "whole_degree_half_toward_positive"
    row["rule"]["buckets"] = [
        {"outcome": "72-73°F", "lower": 71, "lower_inclusive": False, "upper": 73},
        {"outcome": "74-75°F", "lower": 73, "lower_inclusive": False, "upper": 75},
    ]
    return row


class AllStrategyForecastGateTests(unittest.TestCase):
    def test_switch_defaults_on_and_can_be_disabled(self) -> None:
        with patch.dict(os.environ, {}, clear=True):
            self.assertTrue(trading_config()["global_forecast_gate"])
            os.environ["GLOBAL_FORECAST_GATE"] = "false"
            self.assertFalse(trading_config()["global_forecast_gate"])

    def test_reuses_diurnal_temperature_and_weather_checks(self) -> None:
        row = signal()
        passed = assess_forecast_gate(row, daily_forecast())
        self.assertTrue(passed["allowed"])
        self.assertEqual(passed["predicted_rounded"], 73)
        self.assertEqual(assess_forecast_gate(row, daily_forecast(minimum=21.5))["reason"],
                         "forecast_min_not_reached")
        self.assertEqual(assess_forecast_gate(row, daily_forecast(second_class="precip"))["reason"],
                         "forecast_weather_mismatch")
        self.assertEqual(assess_forecast_gate(row, daily_forecast(status="error"))["reason"],
                         "forecast_weather_unknown")
        high = signal(metric="daily_max", value=85.0)
        self.assertEqual(assess_forecast_gate(high, daily_forecast(maximum=30.0))["reason"],
                         "forecast_max_not_reached")

    def test_final_source_outcome_overrides_stale_forecast(self) -> None:
        row = fahrenheit_buckets(signal())
        result = assess_forecast_gate(row, daily_forecast(minimum=21.5, second_class="precip"))
        self.assertTrue(result["allowed"])
        self.assertEqual(result["reason"], "forecast_override_source_final")

    def test_irreversibly_excluded_no_overrides_forecast(self) -> None:
        row = fahrenheit_buckets(signal())
        row["target_outcome"] = "74-75°F"
        row["trade_side"] = "NO"
        row["reason"] = "intraday_impossible_no"
        row["observation"]["status"] = "intraday"
        result = assess_forecast_gate(row, daily_forecast(minimum=21.5))
        self.assertTrue(result["allowed"])
        self.assertEqual(result["reason"], "forecast_override_monotonic_no")
        row["target_outcome"] = "72-73°F"
        self.assertEqual(
            assess_forecast_gate(row, daily_forecast(minimum=21.5))["reason"],
            "forecast_min_not_reached",
        )

    def test_sweep_tail_consensus_requires_observation_agreement(self) -> None:
        row = signal(metric="daily_max", value=18.0)
        row["rule"]["unit"] = "C"
        row["observation"].update({"unit": "C", "status": "intraday"})
        row["target_outcome"] = "18°C"
        row["reason"] = "sweep_tail_winner_yes"
        row["rule"]["buckets"] = [
            {"outcome": "18°C", "lower": 17, "lower_inclusive": False, "upper": 18},
            {"outcome": "19°C", "lower": 18, "lower_inclusive": False, "upper": 19},
        ]
        row["sweep_tail"] = {
            "leader_outcome": "18°C", "leader_yes_probability": 0.995,
            "loser_max_yes_probability": 0.005,
        }
        forecast = daily_forecast(maximum=20.0)
        result = assess_forecast_gate(row, forecast)
        self.assertEqual(result["reason"], "forecast_override_market_consensus")
        row["sweep_tail"]["leader_yes_probability"] = 0.98
        self.assertEqual(assess_forecast_gate(row, forecast)["reason"], "forecast_max_not_reached")
        row["sweep_tail"]["leader_yes_probability"] = 0.995
        row["observation"]["value"] = 19.0
        self.assertEqual(assess_forecast_gate(row, forecast)["reason"], "forecast_max_not_reached")

    def test_gate_keeps_one_audit_record_for_repeated_block(self) -> None:
        with tempfile.TemporaryDirectory() as temp:
            service = RuntimeService(root=ROOT, data_dir=Path(temp) / "data", sync=False)
            service.scanner.forecast_adapter.daily_forecast = Mock(return_value=daily_forecast(minimum=21.5))
            for _ in range(2):
                decision = service._check_forecast_gate(
                    signal(), {"global_forecast_gate": True}, order_type="FAK", price=0.98, size=5.0
                )
                self.assertFalse(decision["allowed"])
            path = service.data_dir / "forecast_gate.jsonl"
            records = [json.loads(line) for line in path.read_text(encoding="utf-8").splitlines()]
            self.assertEqual(len(records), 1)
            self.assertEqual(records[0]["gate_reason"], "forecast_min_not_reached")
            self.assertEqual(records[0]["strategy_reason"], "source_final_winner_yes")

    def test_gtc_path_blocks_before_live_submit(self) -> None:
        with tempfile.TemporaryDirectory() as temp:
            service = RuntimeService(root=ROOT, data_dir=Path(temp) / "data", sync=False)
            service.scanner.forecast_adapter.daily_forecast = Mock(return_value=daily_forecast(minimum=21.5))
            env = {"GLOBAL_FORECAST_GATE": "true", "LIVE_ORDERS": "true", "LIMIT_ORDERS": "true"}
            with patch.dict(os.environ, env, clear=False):
                with patch("weather_runtime.orders.fetch_collateral_usdc", return_value=50.0):
                    with patch("weather_runtime.orders.submit_gtc_buy") as submit:
                        placed = service._auto_place_limit_orders({"rows": [signal()], "summary": {}})
            submit.assert_not_called()
            self.assertEqual(placed[0]["error"], "forecast_gate_blocked")
            self.assertFalse((service.data_dir / "orders.jsonl").exists())

    def test_fak_path_blocks_before_order_record(self) -> None:
        with tempfile.TemporaryDirectory() as temp:
            service = RuntimeService(root=ROOT, data_dir=Path(temp) / "data", sync=False)
            row = signal()
            row["market"] = {"id": "market-1"}
            service.last_result = {"rows": [row], "summary": {}}
            service.scanner.forecast_adapter.daily_forecast = Mock(return_value=daily_forecast(minimum=21.5))

            def mark_opportunity(candidate, *_args):
                candidate["status"] = "opportunity"
                candidate["economics"] = {
                    "tick_size": 0.001, "worst_price": 0.98,
                    "execution_shares": 5.1, "min_order_size": 5,
                }

            with patch.dict(os.environ, {"GLOBAL_FORECAST_GATE": "true"}, clear=False):
                with patch("weather_runtime.service.normalize_market",
                           return_value=SimpleNamespace(market_id="market-1", tick_size=0.001)):
                    with patch.object(service.scanner.clob_client, "fetch_books", return_value={}):
                        with patch.object(service.scanner, "_evaluate_matched_row", side_effect=mark_opportunity):
                            result = service.take_opportunity(
                                event_group_id=row["event_group_id"], target_outcome=row["target_outcome"],
                                live=False, require_locked_no=False,
                            )
            self.assertEqual(result["error"], "forecast_gate_blocked")
            self.assertFalse((service.data_dir / "orders.jsonl").exists())

    def test_resting_gtc_is_canceled_when_gate_fails(self) -> None:
        with tempfile.TemporaryDirectory() as temp:
            service = RuntimeService(root=ROOT, data_dir=Path(temp) / "data", sync=False)
            service.scanner.forecast_adapter.daily_forecast = Mock(return_value=daily_forecast(minimum=21.5))
            service._open_limit_orders["yes-token"] = {
                "order_id": "gtc-1", "keys": {"yes-token"},
                "event_group_id": signal()["event_group_id"],
                "target_outcome": signal()["target_outcome"],
            }
            service._limit_taken_tokens.add("yes-token")
            with patch.dict(os.environ, {"GLOBAL_FORECAST_GATE": "true", "LIVE_ORDERS": "true"}, clear=False):
                with patch("weather_runtime.orders.cancel_order",
                           return_value={"canceled": ["gtc-1"], "not_canceled": {}}) as cancel:
                    canceled = service._auto_cancel_stale_limit_orders({"rows": [signal()]})
            cancel.assert_called_once()
            self.assertEqual(canceled[0]["status"], "cancelled")
            self.assertNotIn("yes-token", service._open_limit_orders)


if __name__ == "__main__":
    unittest.main()
