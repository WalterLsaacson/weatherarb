from __future__ import annotations

import json
import os
import shutil
import tempfile
import unittest
from datetime import datetime, timezone
from pathlib import Path
from typing import Any
from unittest.mock import patch

from weather_runtime.env import trading_config
from weather_runtime.models import Book
from weather_runtime.rules import load_rules, normalize_market
from weather_runtime.scanner import (
    REVERSE_TAIL_LOSER_YES,
    REVERSE_TAIL_WINNER_NO,
    WeatherScanner,
    WeatherScannerConfig,
)
from weather_runtime.service import RuntimeService, _fak_filled
from weather_runtime.sources import WeatherSourceAdapter


ROOT = Path(__file__).resolve().parents[1]
FIXTURES = ROOT / "fixtures"
SCAN_NOW = datetime(2026, 9, 5, 1, tzinfo=timezone.utc)


def _market_payloads(leader_yes: float = 0.995, loser_yes: float = 0.005) -> list[dict[str, Any]]:
    payload = json.loads((FIXTURES / "markets.json").read_text(encoding="utf-8"))
    for market in payload["markets"]:
        is_leader = market["outcome"] == "26"
        yes = leader_yes if is_leader else loser_yes
        market["outcomePrices"] = [str(yes), str(1.0 - yes)]
    return payload["markets"]


def _books(ask: float = 0.005, size: float = 500.0) -> dict[str, Book]:
    payload = json.loads((FIXTURES / "books.json").read_text(encoding="utf-8"))
    books: dict[str, Book] = {}
    for token_id in payload:
        books[token_id] = Book(
            token_id=token_id,
            best_ask=ask,
            best_bid=0.001,
            asks=[{"price": ask, "size": size}],
            bids=[{"price": 0.001, "size": 10}],
            tick_size=0.001,
            min_order_size=1,
            fetched_at=SCAN_NOW.isoformat(),
        )
    return books


def _scanner(**overrides: Any) -> WeatherScanner:
    config = dict(
        sweep_tail_enabled=True,
        sweep_tail_order_usdc=5.0,
        max_ask=0.995,
        min_net_edge=0.0075,
        target_shares=100.0,
        reverse_only=True,
        reverse_order_usdc=1.0,
        reverse_min_price=0.002,
        reverse_max_price=0.05,
        reverse_min_depth_usdc=0.20,
    )
    config.update(overrides)
    return WeatherScanner(config=WeatherScannerConfig(**config))


def _scan(scanner: WeatherScanner, books: dict[str, Book]) -> dict[str, Any]:
    rules = load_rules(FIXTURES / "rules.json")
    markets = [normalize_market(row) for row in _market_payloads()]
    return scanner.scan(markets, rules, books=books, now=SCAN_NOW, fetch_books=False)


class ReverseScannerTests(unittest.TestCase):
    def test_reverse_flips_every_leg_and_sizes_in_fixed_usdc(self) -> None:
        result = _scan(_scanner(), _books(ask=0.005, size=500.0))
        rows = [row for row in result["rows"] if row.get("reverse")]
        self.assertEqual(len(rows), 11)
        reasons = {row["reason"] for row in rows}
        self.assertIn(REVERSE_TAIL_WINNER_NO, reasons)
        self.assertIn(REVERSE_TAIL_LOSER_YES, reasons)
        for row in rows:
            self.assertEqual(row["status"], "opportunity")
            self.assertTrue(row["economics"]["reverse"])
            self.assertEqual(row["economics"]["order_side"], "BUY")
            self.assertLessEqual(row["economics"]["best_ask"], 0.05)
            # $1 / 0.005 = 200 shares, capped by depth.
            self.assertAlmostEqual(row["economics"]["execution_shares"], 200.0, places=2)
            self.assertAlmostEqual(row["economics"]["notional_usdc"], 1.0, places=2)

    def test_leader_yes_becomes_leader_no(self) -> None:
        rows = [row for row in _scan(_scanner(), _books())["rows"] if row.get("reverse")]
        leader = [row for row in rows if row["reason"] == REVERSE_TAIL_WINNER_NO]
        losers = [row for row in rows if row["reason"] == REVERSE_TAIL_LOSER_YES]
        self.assertEqual(len(leader), 1)
        self.assertEqual(len(losers), 10)
        self.assertEqual(leader[0]["trade_side"], "NO")
        self.assertEqual(leader[0]["forward_trade_side"], "YES")
        self.assertEqual({row["trade_side"] for row in losers}, {"YES"})
        self.assertEqual({row["forward_trade_side"] for row in losers}, {"NO"})
        # Reverse token is the other side of the same market.
        self.assertNotEqual(leader[0]["book_token_id"], leader[0]["forward_token_id"])

    def test_ask_above_reverse_cap_is_rejected(self) -> None:
        result = _scan(_scanner(), _books(ask=0.06, size=500.0))
        rows = [row for row in result["rows"] if row.get("reverse")]
        self.assertTrue(rows)
        self.assertTrue(all(row["status"] == "no_trade" for row in rows))
        self.assertEqual({row["reason"] for row in rows}, {"reverse_ask_out_of_band"})

    def test_multi_level_book_never_exceeds_fixed_budget(self) -> None:
        # A cheap top level followed by expensive ones must not blow the $1 cap.
        payload = json.loads((FIXTURES / "books.json").read_text(encoding="utf-8"))
        books: dict[str, Book] = {}
        for token_id in payload:
            books[token_id] = Book(
                token_id=token_id,
                best_ask=0.002,
                best_bid=0.001,
                asks=[{"price": 0.002, "size": 100.0}, {"price": 0.04, "size": 1000.0}],
                bids=[{"price": 0.001, "size": 10}],
                tick_size=0.001,
                min_order_size=1,
                fetched_at=SCAN_NOW.isoformat(),
            )
        rows = [row for row in _scan(_scanner(), books)["rows"] if row.get("reverse")]
        self.assertTrue(rows)
        self.assertEqual({row["status"] for row in rows}, {"opportunity"})
        for row in rows:
            economics = row["economics"]
            self.assertLessEqual(economics["notional_usdc"], 1.0 + 1e-9)
            self.assertAlmostEqual(economics["execution_shares"], 120.0, places=2)
            self.assertAlmostEqual(economics["execution_price"], 1.0 / 120.0, places=6)

    def test_ask_below_market_tick_is_rejected(self) -> None:
        # 0.01-tick books cannot quote 0.005; rounding would send price 0.
        payload = json.loads((FIXTURES / "books.json").read_text(encoding="utf-8"))
        books: dict[str, Book] = {}
        for token_id in payload:
            books[token_id] = Book(
                token_id=token_id,
                best_ask=0.005,
                best_bid=0.001,
                asks=[{"price": 0.005, "size": 500.0}],
                bids=[{"price": 0.001, "size": 10}],
                tick_size=0.01,
                min_order_size=5,
                fetched_at=SCAN_NOW.isoformat(),
            )
        rows = [row for row in _scan(_scanner(), books)["rows"] if row.get("reverse")]
        self.assertTrue(rows)
        self.assertEqual({row["reason"] for row in rows}, {"reverse_below_tick"})

    def test_thin_reverse_book_is_rejected(self) -> None:
        # 0.01 * 5 shares = $0.05, below the $0.20 depth floor.
        result = _scan(_scanner(), _books(ask=0.01, size=5.0))
        rows = [row for row in result["rows"] if row.get("reverse")]
        self.assertTrue(rows)
        self.assertEqual({row["reason"] for row in rows}, {"reverse_no_liquidity"})

    def test_reverse_mode_does_not_queue_forward_tokens_for_trading(self) -> None:
        rows = [row for row in _scan(_scanner(), _books())["rows"] if row.get("reverse")]
        forward_tokens = {row["forward_token_id"] for row in rows}
        book_tokens = {row["book_token_id"] for row in rows}
        self.assertFalse(forward_tokens & book_tokens)


class ReverseServiceTests(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.mkdtemp()
        self.data_dir = Path(self.tmp) / "data"
        self.data_dir.mkdir(parents=True, exist_ok=True)

    def tearDown(self) -> None:
        shutil.rmtree(self.tmp, ignore_errors=True)

    def _service(self) -> RuntimeService:
        return RuntimeService(
            root=FIXTURES,
            data_dir=self.data_dir,
            fixture=FIXTURES,
            sync=False,
            scanner_config=WeatherScannerConfig(reverse_only=True),
        )

    def test_reverse_tickets_are_ranked_cheapest_first(self) -> None:
        service = RuntimeService(
            root=FIXTURES,
            data_dir=self.data_dir,
            fixture=None,
            sync=False,
            scanner_config=WeatherScannerConfig(reverse_only=True),
        )
        rows = []
        for token, event, ask in (("t1", "ev-b", 0.03), ("t2", "ev-a", 0.001), ("t3", "ev-c", 0.02)):
            rows.append(
                {
                    "status": "opportunity",
                    "reverse": True,
                    "reason": "reverse_sweep_tail_winner_yes",
                    "book_token_id": token,
                    "winning_token_id": token,
                    "event_group_id": event,
                    "target_outcome": "30C",
                    "trade_side": "YES",
                    "order_side": "BUY",
                    "economics": {"execution_price": ask, "reverse": True},
                }
            )
        calls: list[str] = []
        service.take_opportunity = lambda **kwargs: (  # type: ignore[assignment]
            calls.append(kwargs["event_group_id"]) or {"ok": True}
        )
        cfg = {
            "live_orders": True,
            "reverse_orders": True,
            "reverse_daily_order_cap": 8,
            "reverse_weekly_spend_cap": 25,
            "reverse_order_usdc": 1,
        }
        with patch("weather_runtime.env.trading_config", return_value=cfg):
            service._auto_take_opportunities({"rows": rows})
        self.assertEqual(calls, ["ev-a", "ev-c", "ev-b"])

    def test_reverse_mode_disables_gtc_limit_orders(self) -> None:
        service = RuntimeService(
            root=FIXTURES,
            data_dir=self.data_dir,
            fixture=None,
            sync=False,
            scanner_config=WeatherScannerConfig(reverse_only=True),
        )
        cfg = {"reverse_only": True, "limit_orders": True, "live_orders": True, "limit_order_usdc": 5}
        with patch("weather_runtime.env.trading_config", return_value=cfg):
            self.assertEqual(service._auto_place_limit_orders({"rows": []}), [])

    def _live_service(self) -> RuntimeService:
        return RuntimeService(
            root=FIXTURES,
            data_dir=self.data_dir,
            fixture=None,
            sync=False,
            scanner_config=WeatherScannerConfig(reverse_only=True),
        )

    def test_reverse_log_records_opportunity_and_resolution_once(self) -> None:
        service = self._live_service()
        result = {
            "summary": {"scanned_at": "2026-12-02T10:00:00+00:00"},
            "rows": [
                {
                    "reverse": True,
                    "status": "opportunity",
                    "event_group_id": "ev-1",
                    "market_id": "m-1",
                    "target_outcome": "30C",
                    "trade_side": "NO",
                    "book_token_id": "rev-token",
                    "forward_token_id": "fwd-token",
                    "forward_trade_side": "YES",
                    "forward_reason": "sweep_tail_winner_yes",
                    "reason": "reverse_sweep_tail_winner_yes",
                    "source_status": "final",
                    "economics": {
                        "best_ask": 0.005,
                        "execution_price": 0.005,
                        "execution_shares": 200.0,
                        "notional_usdc": 1.0,
                        "ask_depth_usdc": 2.5,
                        "tick_size": 0.001,
                    },
                    "observation": {
                        "status": "final",
                        "value": 30.0,
                        "evidence_hash": "ev-hash-1",
                        "observed_at": "2026-12-02T09:59:00+00:00",
                    },
                    "matched_outcome": "30C",
                }
            ],
        }
        service._persist_reverse(result)
        service._persist_reverse(result)  # identical scan must dedupe
        records = [
            json.loads(line)
            for line in (self.data_dir / "reverse_opportunities.jsonl").read_text().splitlines()
            if line.strip()
        ]
        self.assertEqual(len(records), 2)
        kinds = {row["record_type"] for row in records}
        self.assertEqual(kinds, {"opportunity", "resolution"})
        opp = [row for row in records if row["record_type"] == "opportunity"][0]
        self.assertEqual(opp["token_id"], "rev-token")
        self.assertAlmostEqual(opp["notional_usdc"], 1.0)
        res = [row for row in records if row["record_type"] == "resolution"][0]
        self.assertEqual(res["final_bucket"], "30C")
        self.assertEqual(res["final_value"], 30.0)

    def test_cleanup_keeps_reverse_log_but_truncates_candidates(self) -> None:
        service = self._live_service()
        (self.data_dir / "candidates.jsonl").write_text('{"a": 1}\n', encoding="utf-8")
        (self.data_dir / "reverse_opportunities.jsonl").write_text('{"b": 2}\n', encoding="utf-8")
        service._maybe_cleanup_data_dir(force=True)
        self.assertEqual((self.data_dir / "candidates.jsonl").read_text().strip(), "")
        self.assertTrue((self.data_dir / "reverse_opportunities.jsonl").read_text().strip())

    def test_daily_cap_blocks_after_configured_orders(self) -> None:
        service = self._service()
        service._roll_reverse_counters()
        service._reverse_state["day_orders"] = 8
        allowed, reason = service._reverse_budget_available(
            {"reverse_daily_order_cap": 8, "reverse_weekly_spend_cap": 25, "reverse_order_usdc": 1}
        )
        self.assertFalse(allowed)
        self.assertEqual(reason, "reverse_daily_cap")

    def test_weekly_spend_cap_blocks_before_order(self) -> None:
        service = self._service()
        service._roll_reverse_counters()
        service._reverse_state["week_spend"] = 24.5
        allowed, reason = service._reverse_budget_available(
            {"reverse_daily_order_cap": 8, "reverse_weekly_spend_cap": 25, "reverse_order_usdc": 1}
        )
        self.assertFalse(allowed)
        self.assertEqual(reason, "reverse_weekly_cap")

    def test_counters_roll_on_new_day_and_week(self) -> None:
        service = self._service()
        service._reverse_state.update(
            {"day": "2000-01-01", "day_orders": 5, "week": "2000-W01", "week_spend": 9.0}
        )
        service._roll_reverse_counters()
        self.assertEqual(service._reverse_state["day_orders"], 0)
        self.assertEqual(service._reverse_state["week_spend"], 0.0)
        self.assertEqual(service._reverse_state["day"], service._reverse_day_key())

    def test_state_survives_restart(self) -> None:
        service = self._service()
        service._reverse_taken_tokens.update({"token-a"})
        service._reverse_state["week_spend"] = 12.5
        service._persist_reverse_state()
        reloaded = self._service()
        self.assertIn("token-a", reloaded._reverse_taken_tokens)
        self.assertAlmostEqual(float(reloaded._reverse_state["week_spend"]), 12.5, places=6)


class ReverseGateRemovalTests(unittest.TestCase):
    def test_reverse_uses_0995_leader_threshold_forward_uses_099(self) -> None:
        rules = load_rules(FIXTURES / "rules.json")
        payload = _market_payloads(leader_yes=0.993, loser_yes=0.001)
        normalized = [normalize_market(row) for row in payload]
        market_map = {m.market_id: m for m in normalized}
        forward = WeatherScanner(config=WeatherScannerConfig(sweep_tail_enabled=True))
        self.assertIsNotNone(forward._sweep_tail_group(rules, market_map, normalized))
        reverse = _scanner(reverse_leader_min=0.995)
        # 0.993 clears the forward 0.99 gate but not the reverse 0.995 gate.
        self.assertIsNone(reverse._sweep_tail_group(rules, market_map, normalized))
        payload = _market_payloads(leader_yes=0.996, loser_yes=0.001)
        normalized = [normalize_market(row) for row in payload]
        market_map = {m.market_id: m for m in normalized}
        group = reverse._sweep_tail_group(rules, market_map, normalized)
        self.assertIsNotNone(group)
        self.assertAlmostEqual(group["leader_min"], 0.995)

    def test_reverse_skips_regime_and_extreme_delay_blocks(self) -> None:
        future = "2026-09-06 18:00"
        snapshot = {
            "block_reason": "regime_change",
            "phase": "regime_change",
            "continuity": {"status": "regime_change"},
            "max_window_end_local": future,
            "min_window_end_local": future,
        }
        rules = load_rules(FIXTURES / "rules.json")
        markets = [normalize_market(row) for row in _market_payloads()]
        books = _books(ask=0.005, size=500.0)
        with patch(
            "weather_runtime.scanner.WeatherScanner._diurnal_snapshot",
            return_value=snapshot,
        ):
            forward = WeatherScanner(config=WeatherScannerConfig(sweep_tail_enabled=True))
            fwd = forward.scan(markets, rules, books=books, now=SCAN_NOW, fetch_books=False)
            self.assertTrue(
                any(r.get("reason") == "sweep_tail_regime_change" for r in fwd["rows"])
            )
            rev_scanner = _scanner()
            rev = rev_scanner.scan(
                markets, rules, books=books, now=SCAN_NOW, fetch_books=False
            )
        blocked = [
            r for r in rev["rows"]
            if r.get("reason") in {"sweep_tail_regime_change", "sweep_tail_before_extreme_delay"}
        ]
        self.assertEqual(blocked, [])
        self.assertTrue(any(r.get("reverse") and r.get("status") == "opportunity"
                            for r in rev["rows"]))

    def test_gate_flags_default_to_off_for_reverse(self) -> None:
        config = WeatherScannerConfig(reverse_only=True)
        self.assertAlmostEqual(config.reverse_leader_min, 0.995)
        self.assertTrue(config.reverse_allow_intraday)
        self.assertTrue(config.reverse_ignore_regime)
        self.assertTrue(config.reverse_ignore_extreme_delay)

    def test_intraday_can_be_disabled_explicitly(self) -> None:
        scanner = _scanner(reverse_allow_intraday=False)
        market = normalize_market(_market_payloads()[0])
        row: dict[str, Any] = {}
        rows: list[dict[str, Any]] = []
        scanner._queue_matched_trade(
            row, rows, [], market,
            bucket=type("B", (), {"to_dict": lambda self: {}, "outcome": "22 or below"})(),
            trade_side="YES", is_target=True, source_status="intraday",
            reason="sweep_tail_winner_yes", history=["X"],
        )
        self.assertEqual(rows[-1]["status"], "no_trade")
        self.assertEqual(rows[-1]["reason"], "reverse_intraday_disabled")


class ForwardPaperTests(unittest.TestCase):
    def test_forward_twin_is_evaluated_but_never_tradeable(self) -> None:
        scanner = _scanner(forward_paper=True, forward_paper_reasons="sweep_tail")
        # Forward book at 0.995 passes the sweep price gate.
        rows = _scan(scanner, _books(ask=0.995, size=500.0))["rows"]
        paper = [r for r in rows if r.get("paper_forward")]
        self.assertEqual(len(paper), 11)
        self.assertTrue(all(r["status"] == "paper_opportunity" for r in paper))
        self.assertTrue(all(r["paper_forward"] for r in paper))
        self.assertFalse(any(r["status"] == "opportunity" and r.get("paper_forward") for r in rows))

    def test_paper_reasons_filter(self) -> None:
        scanner = _scanner(forward_paper=True, forward_paper_reasons="intraday_impossible")
        rows = _scan(scanner, _books(ask=0.995, size=500.0))["rows"]
        self.assertEqual([r for r in rows if r.get("paper_forward")], [])

    def test_forward_paper_ledger_records_opportunity(self) -> None:
        service = RuntimeService(
            root=FIXTURES, data_dir=Path(tempfile.mkdtemp()), fixture=None, sync=False,
            scanner_config=WeatherScannerConfig(reverse_only=True, forward_paper=True),
        )
        result = {
            "summary": {"scanned_at": "2026-12-03T08:00:00+00:00"},
            "rows": [
                {
                    "paper_forward": True,
                    "status": "paper_opportunity",
                    "event_group_id": "ev-fp",
                    "market_id": "m-fp",
                    "target_outcome": "12C",
                    "trade_side": "NO",
                    "book_token_id": "fp-token",
                    "reason": "source_final_loser_no",
                    "source_status": "final",
                    "economics": {"best_ask": 0.99, "execution_price": 0.99,
                                  "execution_shares": 10.0, "notional_usdc": 9.9,
                                  "net_edge": 0.007, "tick_size": 0.001},
                    "observation": {"status": "final", "value": 12.0,
                                    "evidence_hash": "ev-hash-fp"},
                    "matched_outcome": "12C",
                }
            ],
        }
        service._persist_forward_paper(result)
        records = [json.loads(l) for l in
                   (service.data_dir / "forward_paper.jsonl").read_text().splitlines() if l.strip()]
        kinds = {r["record_type"] for r in records}
        self.assertEqual(kinds, {"opportunity", "resolution"})
        opp = [r for r in records if r["record_type"] == "opportunity"][0]
        self.assertEqual(opp["token_id"], "fp-token")
        self.assertEqual(opp["reason"], "source_final_loser_no")


class ReverseSelectionTests(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.mkdtemp()
        self.data_dir = Path(self.tmp) / "data"
        self.data_dir.mkdir(parents=True, exist_ok=True)
        self.service = RuntimeService(
            root=FIXTURES, data_dir=self.data_dir, fixture=None, sync=False,
            scanner_config=WeatherScannerConfig(reverse_only=True),
        )

    def tearDown(self) -> None:
        shutil.rmtree(self.tmp, ignore_errors=True)

    def _row(self, token: str, forward_reason: str, ask: float = 0.005) -> dict[str, Any]:
        return {
            "status": "opportunity",
            "reverse": True,
            "reason": "reverse_" + forward_reason,
            "forward_reason": forward_reason,
            "book_token_id": token,
            "winning_token_id": token,
            "event_group_id": "ev-" + token,
            "target_outcome": "X",
            "trade_side": "NO",
            "order_side": "BUY",
            "economics": {"execution_price": ask, "reverse": True},
        }

    def _run(self, rows, cfg_extra=None):
        calls: list[str] = []
        self.service.take_opportunity = lambda **kw: (
            calls.append(kw["event_group_id"]) or {"ok": True}
        )
        cfg = {
            "live_orders": True,
            "reverse_orders": True,
            "reverse_daily_order_cap": 8,
            "reverse_weekly_spend_cap": 25,
            "reverse_order_usdc": 1,
            "reverse_leader_only": True,
            "reverse_exclude_source_final": True,
        }
        cfg.update(cfg_extra or {})
        with patch("weather_runtime.env.trading_config", return_value=cfg):
            self.service._auto_take_opportunities({"rows": rows})
        return calls

    def test_only_sweep_leader_no_is_taken(self) -> None:
        rows = [
            self._row("a", "sweep_tail_winner_yes"),
            self._row("b", "sweep_tail_loser_no"),
            self._row("c", "intraday_impossible_no"),
            self._row("d", "source_final_loser_no"),
        ]
        self.assertEqual(self._run(rows), ["ev-a"])

    def test_diurnal_max_strategy_takes_only_diurnal_max_within_cap(self) -> None:
        rows = [
            self._row("a", "diurnal_max_loser_no", ask=0.01),
            self._row("b", "diurnal_max_winner_yes", ask=0.12),
            self._row("c", "diurnal_max_loser_no", ask=0.25),   # above 0.20 cap
            self._row("f", "diurnal_max_loser_no", ask=0.005),  # below edge floor
            self._row("d", "diurnal_min_loser_no", ask=0.01),
            self._row("e", "sweep_tail_winner_yes", ask=0.006),
        ]
        calls = self._run(rows, {
            "reverse_leader_only": False,
            "reverse_strategy": "diurnal_max",
            "reverse_diurnal_max_price": 0.20,
        })
        self.assertEqual(sorted(calls), ["ev-a", "ev-b"])

    def test_all_strategy_takes_every_reverse_leg(self) -> None:
        rows = [
            self._row("a", "diurnal_max_loser_no", ask=0.01),
            self._row("b", "sweep_tail_winner_yes", ask=0.006),
            self._row("c", "intraday_impossible_no", ask=0.001),
        ]
        calls = self._run(rows, {
            "reverse_leader_only": False,
            "reverse_strategy": "all",
        })
        self.assertEqual(sorted(calls), ["ev-a", "ev-b", "ev-c"])

    def test_source_final_can_be_allowed(self) -> None:
        rows = [
            self._row("a", "sweep_tail_winner_yes"),
            self._row("d", "source_final_loser_no"),
        ]
        calls = self._run(rows, {"reverse_exclude_source_final": False,
                                 "reverse_leader_only": False})
        self.assertEqual(sorted(calls), ["ev-a", "ev-d"])
    def test_defaults(self) -> None:
        with patch.dict(os.environ, {}, clear=False):
            for key in list(os.environ):
                if key.startswith("REVERSE_"):
                    os.environ.pop(key, None)
            cfg = trading_config()
        self.assertFalse(cfg["reverse_only"])
        self.assertFalse(cfg["reverse_orders"])
        self.assertAlmostEqual(cfg["reverse_order_usdc"], 1.0)
        self.assertAlmostEqual(cfg["reverse_max_price"], 0.05)
        self.assertAlmostEqual(cfg["reverse_min_price"], 0.001)
        self.assertAlmostEqual(cfg["reverse_min_depth_usdc"], 0.20)
        self.assertEqual(cfg["reverse_daily_order_cap"], 8)
        self.assertAlmostEqual(cfg["reverse_weekly_spend_cap"], 25.0)
        self.assertAlmostEqual(cfg["reverse_retry_window_s"], 300.0)
        self.assertAlmostEqual(cfg["reverse_retry_interval_s"], 60.0)

    def test_zero_cap_means_unlimited(self) -> None:
        with patch.dict(os.environ, {"REVERSE_DAILY_ORDER_CAP": "0",
                                     "REVERSE_WEEKLY_SPEND_CAP": "0"}):
            cfg = trading_config()
        self.assertEqual(cfg["reverse_daily_order_cap"], 0)
        self.assertEqual(cfg["reverse_weekly_spend_cap"], 0.0)

    def test_unlimited_cap_never_blocks(self) -> None:
        service = RuntimeService(
            root=FIXTURES,
            data_dir=Path(tempfile.mkdtemp()),
            fixture=None,
            sync=False,
            scanner_config=WeatherScannerConfig(reverse_only=True),
        )
        service._roll_reverse_counters()
        service._reverse_state["day_orders"] = 9999
        service._reverse_state["week_spend"] = 9999.0
        allowed, reason = service._reverse_budget_available(
            {"reverse_daily_order_cap": 0, "reverse_weekly_spend_cap": 0,
             "reverse_order_usdc": 1}
        )
        self.assertTrue(allowed)
        self.assertEqual(reason, "")

    def test_env_overrides(self) -> None:
        with patch.dict(
            os.environ,
            {
                "REVERSE_ONLY": "true",
                "REVERSE_ORDERS": "true",
                "REVERSE_ORDER_USDC": "1",
                "REVERSE_MAX_PRICE": "0.03",
                "REVERSE_DAILY_ORDER_CAP": "6",
            },
        ):
            cfg = trading_config()
        self.assertTrue(cfg["reverse_only"])
        self.assertTrue(cfg["reverse_orders"])
        self.assertAlmostEqual(cfg["reverse_max_price"], 0.03)
        self.assertEqual(cfg["reverse_daily_order_cap"], 6)


class PreviousSeriesCacheTests(unittest.TestCase):
    """A transient empty baseline must not stay pinned until restart."""

    class _Fake(WeatherSourceAdapter):
        def __init__(self, series):
            super().__init__()
            self._series = series
            self.calls = 0

        def _payload(self, rule, *, now=None):
            self.calls += 1
            return {}, "http://fake"

        def _evaluate(self, *args, **kwargs):
            return type("Evidence", (), {"series": self._series})()

    def _rule(self):
        return load_rules(FIXTURES / "rules.json")[0]

    def test_empty_series_is_retried_after_ttl(self) -> None:
        adapter = self._Fake([])
        rule = self._rule()
        adapter.previous_day_series(rule)
        adapter.previous_day_series(rule)
        self.assertEqual(adapter.calls, 1)  # suppressed inside the TTL
        with patch("weather_runtime.sources._PREVIOUS_SERIES_EMPTY_RETRY_S", 0.0):
            adapter.previous_day_series(rule)
        self.assertEqual(adapter.calls, 2)  # retried once the TTL passed

    def test_non_empty_series_is_cached(self) -> None:
        adapter = self._Fake([{"timestamp": "2026-09-04T10:00:00+00:00", "temp": 20.0}])
        rule = self._rule()
        adapter.previous_day_series(rule)
        adapter.previous_day_series(rule)
        self.assertEqual(adapter.calls, 1)


class FakFillTests(unittest.TestCase):
    def test_matched_status_is_a_fill(self) -> None:
        self.assertTrue(_fak_filled({"status": "matched"}))

    def test_size_matched_is_a_fill(self) -> None:
        self.assertTrue(_fak_filled({"status": "live", "exchange": {"size_matched": "4.2"}}))

    def test_empty_fak_is_not_a_fill(self) -> None:
        self.assertFalse(_fak_filled({"status": "live", "exchange": {"size_matched": "0"}}))
        self.assertFalse(_fak_filled({"status": "unfilled"}))


if __name__ == "__main__":
    unittest.main()

