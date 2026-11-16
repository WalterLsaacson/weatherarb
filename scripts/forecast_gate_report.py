"""Evaluate forecast gate blocks against settled Polymarket market outcomes.

Each unique market/side/strategy/order type is counted once. A GTC block is
counterfactual: its resting limit order might not have filled, so this report
measures directional correctness rather than realized P&L.
"""

from __future__ import annotations

import argparse
import json
import urllib.error
import urllib.parse
import urllib.request
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path


def market_result(market: dict) -> str:
    if market.get("umaResolutionStatus") != "resolved" or not market.get("closed"):
        return "pending"
    prices = market.get("outcomePrices") or []
    if isinstance(prices, str):
        try:
            prices = json.loads(prices)
        except ValueError:
            return "unavailable"
    if len(prices) != 2:
        return "unavailable"
    try:
        yes_price, no_price = float(prices[0]), float(prices[1])
    except (TypeError, ValueError):
        return "unavailable"
    if yes_price == 1.0 and no_price == 0.0:
        return "YES"
    if yes_price == 0.0 and no_price == 1.0:
        return "NO"
    return "pending"


def market_result_batch(market_ids: list[str]) -> dict[str, str]:
    results = {market_id: "unavailable" for market_id in market_ids}
    for closed in (True, False):
        query = urllib.parse.urlencode(
            [("id", market_id) for market_id in market_ids]
            + [("closed", str(closed).lower()), ("limit", str(len(market_ids)))]
        )
        request = urllib.request.Request(
            "https://gamma-api.polymarket.com/markets?" + query,
            headers={"User-Agent": "weatherarb-forecast-audit/1.0"},
        )
        try:
            with urllib.request.urlopen(request, timeout=15) as response:
                markets = json.load(response)
        except (OSError, ValueError, urllib.error.HTTPError):
            continue
        if isinstance(markets, list):
            for market in markets:
                market_id = str(market.get("id") or "")
                if market_id in results:
                    results[market_id] = market_result(market)
    return results


def report(path: Path) -> dict:
    first: dict[tuple[str, str, str, str], dict] = {}
    checks = Counter()
    overrides = Counter()
    for line in path.open(encoding="utf-8"):
        try:
            row = json.loads(line)
        except ValueError:
            continue
        checks[row.get("decision") or "unknown"] += 1
        if row.get("decision") == "allow" and str(row.get("gate_reason") or "").startswith("forecast_override_"):
            overrides[str(row.get("gate_reason"))] += 1
        if row.get("decision") != "block" or not row.get("market_id"):
            continue
        key = (
            str(row.get("market_id")), str(row.get("trade_side")),
            str(row.get("strategy_reason")), str(row.get("order_type")),
        )
        first.setdefault(key, row)
    market_ids = sorted({key[0] for key in first})
    batches = [market_ids[index:index + 40] for index in range(0, len(market_ids), 40)]
    outcomes: dict[str, str] = {}
    with ThreadPoolExecutor(max_workers=6) as pool:
        for batch_result in pool.map(market_result_batch, batches):
            outcomes.update(batch_result)
    by_order_type: dict[str, Counter] = {}
    by_gate_reason: dict[str, Counter] = {}
    unique_signals: dict[tuple[str, str, str], dict] = {}
    samples: dict[str, list[dict]] = {"missed_wins": [], "correct_blocks": []}
    for key, row in first.items():
        unique_signals.setdefault(key[:3], row)
        resolved = outcomes[key[0]]
        if resolved in {"pending", "unavailable"}:
            verdict = resolved
        elif resolved == key[1]:
            verdict = "missed_win"
        else:
            verdict = "correct_block"
        by_order_type.setdefault(key[3], Counter())[verdict] += 1
        by_gate_reason.setdefault(str(row.get("gate_reason")), Counter())[verdict] += 1
        sample_key = "missed_wins" if verdict == "missed_win" else "correct_blocks"
        if verdict in {"missed_win", "correct_block"} and len(samples[sample_key]) < 20:
            samples[sample_key].append({
                "event_group_id": row.get("event_group_id"),
                "target_outcome": row.get("target_outcome"),
                "trade_side": key[1],
                "order_type": key[3],
                "gate_reason": row.get("gate_reason"),
                "observed": (row.get("gate") or {}).get("observed"),
                "predicted_rounded": (row.get("gate") or {}).get("predicted_rounded"),
            })
    unique_outcomes = Counter()
    resolved_events: set[str] = set()
    for key, row in unique_signals.items():
        resolved = outcomes[key[0]]
        if resolved in {"pending", "unavailable"}:
            unique_outcomes[resolved] += 1
        elif resolved == key[1]:
            unique_outcomes["missed_win"] += 1
            resolved_events.add(str(row.get("event_group_id") or ""))
        else:
            unique_outcomes["correct_block"] += 1
            resolved_events.add(str(row.get("event_group_id") or ""))
    return {
        "source": str(path),
        "raw_checks": dict(checks),
        "override_checks": dict(overrides),
        "unique_blocked_candidates": len(first),
        "unique_blocked_signals": len(unique_signals),
        "unique_signal_outcomes": dict(unique_outcomes),
        "resolved_event_groups": len(resolved_events),
        "by_order_type": {key: dict(value) for key, value in by_order_type.items()},
        "by_gate_reason": {key: dict(value) for key, value in by_gate_reason.items()},
        "samples": samples,
        "notes": "GTC results indicate directional correctness only; blocked limit orders may not have filled.",
    }


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument(
        "--log", type=Path,
        default=Path(__file__).resolve().parents[1] / "data/pm-weather-live/forecast_gate.jsonl",
    )
    args = parser.parse_args()
    print(json.dumps(report(args.log), ensure_ascii=False, indent=2))
