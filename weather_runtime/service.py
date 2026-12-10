"""Stateful standalone weather scanner service used by the 8793 board."""

from __future__ import annotations

import copy
import json
import queue
import threading
import time
import uuid
from collections import deque
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Optional

from .books import ClobClient
from .dynamic_exit import DynamicExitManager
from .markets import (
    GammaClient,
    catalog_event_groups,
    filter_catalog_groups_in_horizon,
    filter_market_rows_in_horizon,
    flatten_event_markets,
    load_market_rows,
    merge_event_groups,
    observation_in_horizon,
    snapshot_payload,
    weather_markets,
)
from .discovery import discover_rules
from .models import WeatherMarket, as_float, parse_time, utc_now
from .diurnal import DIURNAL_REASONS
from .forecast_gate import assess_forecast_gate
from .rules import (
    RuleError,
    bucket_for_outcome,
    bucket_for_value,
    bucket_impossible_while_open,
    load_rules,
    load_timezone,
    norm_outcome,
    normalize_market,
    parse_bucket,
    parse_rule,
)
from .scanner import (
    SWEEP_TAIL_REASONS,
    WeatherScanner,
    WeatherScannerConfig,
    extrema_from_rows,
    is_regime_change_snapshot,
)
from .sources import JsonHttp, series_from_raw
from .storage import (
    append_jsonl,
    append_jsonl_dedup,
    load_json,
    read_jsonl,
    write_json_atomic,
)


_DATA_CLEANUP_INTERVAL_S = 36 * 3600.0
_DATA_CLEANUP_TRUNCATE = (
    "scan.jsonl",
    "source_observations.jsonl",
    "synoptic_watch.jsonl",
    "candidates.jsonl",
)
_DATA_CLEANUP_DELETE_SUFFIXES = (".old", ".lock")
def slim_board_groups(groups: Any) -> list[dict[str, Any]]:
    """Compact groups for the event list and SSE. Detail still reads last_result."""

    slim: list[dict[str, Any]] = []
    if not isinstance(groups, list):
        return slim
    for group in groups:
        if not isinstance(group, dict):
            continue
        slim.append(
            {
                "event_group_id": group.get("event_group_id"),
                "question": group.get("question"),
                "station_id": group.get("station_id"),
                "unit": group.get("unit"),
                "metric": group.get("metric"),
                "source_status": group.get("source_status"),
                "bucket_match_consistent": group.get("bucket_match_consistent"),
                "matched_bucket": group.get("matched_bucket"),
                "market_count": group.get("market_count"),
                "matched_market_count": group.get("matched_market_count"),
                "candidate_count": group.get("candidate_count"),
                "diurnal_candidate_count": group.get("diurnal_candidate_count"),
                "diurnal": group.get("diurnal"),
                "status_counts": group.get("status_counts"),
                "rows": _list_rows_for_board(group),
                "markets": [],
            }
        )
    return slim


def _is_diurnal_row(row: dict[str, Any]) -> bool:
    return str(row.get("reason") or "") in DIURNAL_REASONS


def _diurnal_side_enabled(cfg: dict[str, Any], row: dict[str, Any]) -> bool:
    """Yes follows DIURNAL_YES_ORDERS, or DIURNAL_ORDERS when that key is absent."""

    side = str(row.get("trade_side") or "").upper()
    if side == "YES":
        flag = cfg.get("diurnal_yes_orders")
        if flag is None:
            flag = cfg.get("diurnal_orders")
        return bool(flag)
    if side == "NO":
        return bool(cfg.get("diurnal_no_orders"))
    return False


def _list_rows_for_board(group: dict[str, Any]) -> list[dict[str, Any]]:
    rows = [row for row in group.get("rows") or [] if isinstance(row, dict)]
    if not rows:
        return []

    def _edge(row: dict[str, Any]) -> float:
        eco = row.get("economics") if isinstance(row.get("economics"), dict) else {}
        try:
            return float(eco.get("net_edge"))
        except (TypeError, ValueError):
            return -1.0

    finality = [
        row
        for row in rows
        if row.get("status") == "opportunity" and not _is_diurnal_row(row)
    ]
    if finality:
        finality.sort(key=_edge, reverse=True)
        chosen = finality[0]
    else:
        plain = [row for row in rows if not _is_diurnal_row(row)]
        if plain:
            chosen = plain[0]
        else:
            opportunities = [row for row in rows if row.get("status") == "opportunity"]
            if opportunities:
                opportunities.sort(key=_edge, reverse=True)
                chosen = opportunities[0]
            else:
                chosen = rows[0]
    return [_list_row(chosen)]


def _side_label(row: dict[str, Any]) -> str:
    side = str(row.get("trade_side") or "YES").upper()
    order_side = str(row.get("order_side") or "BUY").upper()
    if order_side == "SELL":
        return side + " SELL"
    return side


def _compact_book(book: Any) -> dict[str, Any]:
    if not isinstance(book, dict):
        return {}
    return {
        "best_ask": book.get("best_ask"),
        "best_bid": book.get("best_bid"),
        "fetched_at": book.get("fetched_at"),
        "book_missing": book.get("book_missing"),
        "error": book.get("error"),
    }


def _sweep_tail_log_key(row: dict[str, Any]) -> str:
    event_id = str(row.get("event_group_id") or "")
    record_type = str(row.get("record_type") or "")
    leader_outcome = str(row.get("leader_outcome") or "")
    if record_type != "execution":
        return "{}|{}|{}".format(event_id, record_type, leader_outcome)
    signature = json.dumps(
        [
            [
                item.get("token_id"),
                item.get("status"),
                item.get("reason"),
            ]
            for item in row.get("execution_orders") or []
            if isinstance(item, dict)
        ],
        sort_keys=True,
        separators=(",", ":"),
    )
    return "{}|{}|{}|{}".format(event_id, record_type, leader_outcome, signature)


def _list_row(row: dict[str, Any]) -> dict[str, Any]:
    observation = row.get("observation") if isinstance(row.get("observation"), dict) else {}
    market = row.get("market") if isinstance(row.get("market"), dict) else {}
    rule = row.get("rule") if isinstance(row.get("rule"), dict) else {}
    source = rule.get("source") if isinstance(rule.get("source"), dict) else {}
    economics = row.get("economics") if isinstance(row.get("economics"), dict) else {}
    order_side = str(row.get("order_side") or economics.get("order_side") or "BUY").upper()
    return {
        "market_id": row.get("market_id"),
        "event_group_id": row.get("event_group_id"),
        "status": row.get("status"),
        "reason": row.get("reason"),
        "trade_side": row.get("trade_side"),
        "order_side": order_side,
        "side_label": _side_label({**row, "order_side": order_side}),
        "target_outcome": row.get("target_outcome"),
        "matched_outcome": row.get("matched_outcome"),
        "lifecycle": row.get("lifecycle"),
        "economics": {
            "execution_price": economics.get("execution_price"),
            "net_edge": economics.get("net_edge"),
            "order_side": order_side,
        },
        "book": _compact_book(row.get("book")),
        "observation": {
            "status": observation.get("status"),
            "provider": observation.get("provider"),
            "station_id": observation.get("station_id"),
            "value": observation.get("value"),
            "unit": observation.get("unit"),
            "aggregation": observation.get("aggregation"),
            "reason": observation.get("reason"),
            "observed_at": observation.get("observed_at"),
            "source_timestamp": observation.get("source_timestamp"),
        },
        "market": {
            "question": market.get("question"),
            "outcome": market.get("outcome"),
            "market_id": market.get("market_id"),
        },
        "rule": {
            "timezone": rule.get("timezone"),
            "observation_start": rule.get("observation_start"),
            "metric": rule.get("metric"),
            "unit": rule.get("unit"),
            "manual_approval": rule.get("manual_approval"),
            "source": {"station_id": source.get("station_id")},
        },
    }


def _list_market(row: dict[str, Any]) -> dict[str, Any]:
    return {
        "market_id": row.get("market_id"),
        "outcome": row.get("outcome"),
        "trade_side": row.get("trade_side"),
        "status": row.get("status"),
        "reason": row.get("reason"),
        "book": _compact_book(row.get("book")),
    }


def _take_matches(
    rows: list[dict[str, Any]],
    event_group_id: str,
    target_outcome: str,
) -> list[dict[str, Any]]:
    wanted_event = event_group_id.strip().lower().rstrip("/")
    wanted_outcome = norm_outcome(target_outcome) if target_outcome else ""
    found: list[dict[str, Any]] = []
    for row in rows:
        gid = str(row.get("event_group_id") or "").strip().lower().rstrip("/")
        if gid != wanted_event and wanted_event not in gid:
            continue
        if wanted_outcome:
            actual = norm_outcome(row.get("target_outcome") or row.get("matched_outcome"))
            if actual != wanted_outcome:
                continue
        found.append(row)
    if len(found) <= 1:
        return found
    opportunities = [row for row in found if row.get("status") == "opportunity"]
    if not opportunities:
        return found
    if len(opportunities) == 1:
        return opportunities

    def _edge(row: dict[str, Any]) -> float:
        eco = row.get("economics") if isinstance(row.get("economics"), dict) else {}
        try:
            return float(eco.get("net_edge"))
        except (TypeError, ValueError):
            return -1.0

    opportunities.sort(key=_edge, reverse=True)
    return [opportunities[0]]


_LOCKED_NO_REASONS = {
    "intraday_impossible_no",
    "provisional_loser_no",
    "source_final_loser_no",
}

_LOCKED_SELL_YES_REASONS = {
    "intraday_impossible_sell_yes",
    "provisional_loser_sell_yes",
    "source_final_loser_sell_yes",
}

_LIMIT_ORDER_REASONS = {
    "source_final_winner_yes",
    "source_final_loser_no",
    "intraday_impossible_no",
    "provisional_loser_no",
}
_SKIP_LIMIT_REASONS = {
    "market_not_tradable",
    "missing_yes_token",
    "missing_no_token",
}


def _lock_snapshot(row: dict[str, Any]) -> dict[str, Any]:
    observation = row.get("observation") if isinstance(row.get("observation"), dict) else {}
    rule = row.get("rule") if isinstance(row.get("rule"), dict) else {}
    buckets = []
    for item in rule.get("buckets") or []:
        if isinstance(item, dict):
            try:
                buckets.append(parse_bucket(item))
            except Exception:  # noqa: BLE001
                continue
    target = bucket_for_outcome(row.get("target_outcome") or row.get("matched_outcome"), buckets)
    metric = str(rule.get("metric") or "")
    rounding = str(rule.get("rounding") or "whole_degree_as_published")
    running = observation.get("value")
    impossible = bool(
        target is not None
        and metric in {"daily_min", "daily_max"}
        and bucket_impossible_while_open(metric, running, target, rounding=rounding)
    )
    reason = str(row.get("reason") or "")
    side = str(row.get("trade_side") or "").upper()
    order_side = str(row.get("order_side") or "BUY").upper()
    locked_no = side == "NO" and reason in _LOCKED_NO_REASONS and impossible
    locked_sell_yes = (
        order_side == "SELL"
        and side == "YES"
        and reason in _LOCKED_SELL_YES_REASONS
        and impossible
    )
    return {
        "locked": bool(locked_no or locked_sell_yes),
        "lock_kind": "sell_yes" if locked_sell_yes else ("buy_no" if locked_no else ""),
        "trade_side": side,
        "order_side": order_side,
        "reason": reason,
        "metric": metric,
        "running_value": running,
        "raw_aggregate": observation.get("raw_aggregate"),
        "observation_status": observation.get("status"),
        "station_id": observation.get("station_id"),
        "target_outcome": row.get("target_outcome"),
        "target_bucket": target.to_dict() if target is not None else None,
        "bucket_impossible": impossible,
        "provider": observation.get("provider"),
    }


_FILL_STATUSES = {"submitted", "matched", "live"}


def _exchange_order_id(payload: Any) -> str:
    if not isinstance(payload, dict):
        return ""
    for key in ("order_id", "orderID", "id"):
        value = payload.get(key)
        if value:
            return str(value)
    nested = payload.get("order")
    if isinstance(nested, dict):
        found = _exchange_order_id(nested)
        if found:
            return found
    exchange = payload.get("exchange")
    if isinstance(exchange, dict):
        return _exchange_order_id(exchange)
    return ""


def _limit_lock_token(row: dict[str, Any]) -> str:
    if not isinstance(row, dict):
        return ""
    if str(row.get("order_side") or "BUY").upper() != "BUY":
        return ""
    current_reason = str(row.get("reason") or "")
    if current_reason in _SKIP_LIMIT_REASONS:
        return ""
    reason = str(row.get("match_reason") or current_reason)
    if reason not in _LIMIT_ORDER_REASONS:
        return ""
    return str(row.get("book_token_id") or row.get("winning_token_id") or "")


def _fill_keys(record: Any) -> set[str]:
    if not isinstance(record, dict) or record.get("dry_run"):
        return set()
    status = str(record.get("status") or "")
    exchange = record.get("exchange") if isinstance(record.get("exchange"), dict) else {}
    filled = status in _FILL_STATUSES or bool(exchange.get("ok")) or str(exchange.get("status") or "") in _FILL_STATUSES
    if not filled:
        return set()
    keys: set[str] = set()
    token_id = str(record.get("token_id") or "")
    if token_id:
        keys.add(token_id)
    event_id = str(record.get("event_group_id") or "")
    outcome = str(record.get("target_outcome") or "")
    if event_id and outcome:
        keys.add(event_id + "|" + outcome)
    return keys


def _price_below(price: Any, minimum: Any) -> bool:
    """True when ``price`` is strictly under ``minimum``. Equality still buys."""

    try:
        return float(price) + 1e-9 < float(minimum)
    except (TypeError, ValueError):
        return True


def _diurnal_buy_settled(result: Any) -> bool:
    """True when this sighting already bought, or deliberately did not."""

    if not isinstance(result, dict):
        return False
    if result.get("ok"):
        return True
    error = str(result.get("error") or "")
    if error in {
        "diurnal_price_below_min",
        "already_taken",
        "diurnal_orders_disabled",
        "diurnal_yes_orders_disabled",
        "diurnal_no_orders_disabled",
    }:
        return True
    order = result.get("order") if isinstance(result.get("order"), dict) else {}
    status = str(order.get("status") or result.get("status") or "")
    return status in {"submitted", "matched", "live", "error", "blocked"}


def _diurnal_opportunity_keys(rows: Any) -> set[str]:
    """Books already shown as diurnal opportunities. Later scans must not buy them."""

    keys: set[str] = set()
    if not isinstance(rows, list):
        return keys
    for row in rows:
        if not isinstance(row, dict) or row.get("status") != "opportunity":
            continue
        if str(row.get("reason") or "") not in DIURNAL_REASONS:
            continue
        token = str(row.get("book_token_id") or row.get("winning_token_id") or "")
        keys.update(_instrument_keys(row, token))
    return keys


def _fak_filled(record: dict[str, Any]) -> bool:
    """True when the exchange reports a non-zero match for a FAK order."""

    if str(record.get("status") or "") in {"matched", "filled"}:
        return True
    exchange = record.get("exchange")
    if isinstance(exchange, dict):
        try:
            if float(exchange.get("size_matched") or 0) > 0:
                return True
        except (TypeError, ValueError):
            pass
        for trade in exchange.get("trade_ids") or []:
            if trade:
                return True
    return False


def _instrument_keys(row: dict[str, Any], token_id: str = "") -> set[str]:
    keys: set[str] = set()
    token = str(token_id or row.get("book_token_id") or row.get("winning_token_id") or row.get("token_id") or "")
    if token:
        keys.add(token)
    event_id = str(row.get("event_group_id") or "")
    outcome = str(row.get("target_outcome") or "")
    if event_id and outcome:
        keys.add(event_id + "|" + outcome)
    return keys


def _slim_row(row: dict[str, Any]) -> dict[str, Any]:
    item = dict(row)
    observation = item.get("observation")
    if isinstance(observation, dict) and "raw" in observation:
        observation = dict(observation)
        observation.pop("raw", None)
        item["observation"] = observation
    market = item.get("market")
    if isinstance(market, dict) and "raw" in market:
        market = dict(market)
        market.pop("raw", None)
        item["market"] = market
    return item


def _candidate_view(row: dict[str, Any]) -> dict[str, Any]:
    item = _slim_row(row)
    item["lock"] = _lock_snapshot(item)
    order_side = str(item.get("order_side") or (item.get("economics") or {}).get("order_side") or "BUY").upper()
    item["order_side"] = order_side
    item["side_label"] = _side_label(item)
    return item


def _slim_market_view(row: dict[str, Any]) -> dict[str, Any]:
    item = dict(row)
    book = item.get("book")
    if isinstance(book, dict) and "raw" in book:
        book = dict(book)
        book.pop("raw", None)
        item["book"] = book
    return item


def _series_in_group_window(group: dict[str, Any], points: list[dict[str, Any]]) -> list[dict[str, Any]]:
    row = next((item for item in group.get("rows") or [] if isinstance(item, dict)), {})
    rule = row.get("rule") if isinstance(row.get("rule"), dict) else {}
    tz_name = str(rule.get("timezone") or "UTC")
    try:
        zone = load_timezone(tz_name)
    except RuleError:
        zone = timezone.utc
    start = parse_time(rule.get("observation_start"), default_tz=zone)
    end = parse_time(rule.get("observation_end"), default_tz=zone)
    if start is None and end is None:
        return points
    filtered: list[dict[str, Any]] = []
    for point in points:
        if not isinstance(point, dict):
            continue
        stamp = parse_time(point.get("timestamp") or point.get("local_time"), default_tz=zone)
        if stamp is None:
            continue
        if start is not None and stamp < start:
            continue
        if end is not None and stamp > end:
            continue
        filtered.append(point)
    return filtered


class RuntimeService:
    """Owns periodic scans, last snapshot and bounded SSE subscriber queues."""

    def __init__(
        self,
        *,
        root: Path,
        data_dir: Optional[Path] = None,
        markets_file: Optional[Path] = None,
        rules_file: Optional[Path] = None,
        books_file: Optional[Path] = None,
        fixture: Optional[Path] = None,
        proxy: Optional[str] = None,
        interval_s: float = 60.0,
        dry_run: bool = True,
        sync: bool = False,
        scanner_config: Optional[WeatherScannerConfig] = None,
        horizon_hours: float = 24.0,
        latest_persist_interval_s: float = 30.0,
    ):
        self.root = Path(root).resolve()
        self.data_dir = (data_dir or self.root / "data").resolve()
        self.data_dir.mkdir(parents=True, exist_ok=True)
        self.fixture = Path(fixture).resolve() if fixture else None
        if self.fixture and self.fixture.is_dir():
            self.markets_file = self.fixture / "markets.json"
            self.rules_file = self.fixture / "rules.json"
            self.books_file = self.fixture / "books.json"
        else:
            self.markets_file = markets_file or self.data_dir / "market_snapshot.json"
            self.rules_file = rules_file or self.data_dir / "rules.json"
            self.books_file = books_file
        self.proxy = proxy
        self.interval_s = max(1.0, float(interval_s))
        self.dry_run = bool(dry_run)
        self.sync_enabled = bool(sync)
        self.horizon_hours = max(0.0, float(horizon_hours))
        self.catalog_ttl_s = 900.0
        # Backoff after a failed Gamma sync. Short so the next scans keep trying.
        self.catalog_retry_s = 30.0
        self.catalog_groups: list[dict[str, Any]] = []
        self._all_catalog_groups: list[dict[str, Any]] = []
        self._catalog_at = 0.0
        self.latest_persist_interval_s = max(0.0, float(latest_persist_interval_s))
        self._latest_persist_at = 0.0
        self._jsonl_key_cache: dict[str, set[str]] = {}
        # Gamma catalog pages are several MB and can take well over the old 8s
        # deadline on a slow VPN path. CLOB books share this client.
        self.http = JsonHttp(proxy=proxy, timeout=60.0)
        self.scanner = WeatherScanner(
            config=scanner_config,
            source_adapter=None,
            clob_client=None,
        )
        from .env import trading_config
        from .sources import (
            WeatherSourceAdapter,
            _DEFAULT_HTTP_CACHE_TTL_S,
            _WEATHER_HTTP_RETRIES,
            _WEATHER_HTTP_TIMEOUT_S,
        )

        trading = trading_config()
        self.dynamic_exit = DynamicExitManager(data_dir=self.data_dir, config=trading)
        self.scanner.source_adapter = WeatherSourceAdapter(
            http=JsonHttp(proxy=proxy, timeout=_WEATHER_HTTP_TIMEOUT_S, retries=_WEATHER_HTTP_RETRIES),
            http_cache_ttl_s=_DEFAULT_HTTP_CACHE_TTL_S,
        )
        self.scanner.clob_client = ClobClient(
            http=self.http,
            base_url=str(trading.get("clob_host") or "https://clob.polymarket.com"),
        )
        self.lock = threading.RLock()
        self.stop_event = threading.Event()
        self.thread: Optional[threading.Thread] = None
        self._trade_thread: Optional[threading.Thread] = None
        self._trade_lock = threading.Lock()
        self.running = False
        self.ticks = 0
        self.last_error = ""
        self.last_scan_at = ""
        self.last_result: dict[str, Any] = {
            "summary": {
                "scanned_at": "",
                "markets": 0,
                "rules": 0,
                "event_groups": 0,
                "market_match_rate": 0.0,
                "bucket_match_rate": 0.0,
                "book_ready_rate": 0.0,
                "opportunities": 0,
                "dry_run": self.dry_run,
                "live_orders_submitted": 0,
            },
            "rows": [],
            "event_groups": [],
            "books": {},
        }
        self._next_event_id = 0
        self._subscribers: dict[int, queue.Queue[dict[str, Any]]] = {}
        self._subscriber_id = 0
        self._history: deque[dict[str, Any]] = deque(maxlen=64)
        self._gamma_sync_error = ""
        self._series_index: Optional[dict[str, list[dict[str, Any]]]] = None
        self.scan_in_progress = False
        self._extrema: dict[str, dict[str, Any]] = {}
        self._taken_tokens: set[str] = set()
        self._diurnal_taken_tokens: set[str] = set()
        self._diurnal_seen_tokens: set[str] = set()
        self._sweep_tail_taken_tokens: set[str] = set()
        self._sweep_tail_seen_groups: set[str] = set()
        self._sweep_tail_leaders: dict[str, set[str]] = {}
        self._limit_taken_tokens: set[str] = set()
        self._limit_attempted_tokens: set[str] = set()
        self._open_limit_orders: dict[str, dict[str, Any]] = {}
        # Reverse-only ledger: one position per reverse token, plus the
        # day/week burn counters that enforce the $50 bankroll rules.
        self._reverse_taken_tokens: set[str] = set()
        self._reverse_pending: dict[str, dict[str, Any]] = {}
        self._reverse_state: dict[str, Any] = {
            "day": "",
            "day_orders": 0,
            "week": "",
            "week_spend": 0.0,
            "week_orders": 0,
            "week_wins": 0,
        }
        self._data_cleanup_interval_s = _DATA_CLEANUP_INTERVAL_S
        self._last_data_cleanup_at = 0.0
        self._hydrate_last_result()
        self._hydrate_taken()
        self._load_diurnal_seen()
        self._load_sweep_tail_seen()
        self._load_reverse_state()
        self._maybe_cleanup_data_dir(force=False)

    def _reverse_state_path(self) -> Path:
        return self.data_dir / "reverse_state.json"

    def _load_reverse_state(self) -> None:
        stored = load_json(self._reverse_state_path(), default={})
        if isinstance(stored, dict):
            for key in self._reverse_state:
                if key in stored:
                    self._reverse_state[key] = stored[key]
            taken = stored.get("taken_tokens")
            if isinstance(taken, list):
                self._reverse_taken_tokens.update(str(item) for item in taken if item)
        self._roll_reverse_counters()

    def _persist_reverse_state(self) -> None:
        payload = dict(self._reverse_state)
        payload["taken_tokens"] = sorted(self._reverse_taken_tokens)[-500:]
        try:
            write_json_atomic(self._reverse_state_path(), payload)
        except OSError:
            pass

    @staticmethod
    def _reverse_day_key(now: Optional[datetime] = None) -> str:
        return (now or utc_now()).astimezone(timezone.utc).strftime("%Y-%m-%d")

    @staticmethod
    def _reverse_week_key(now: Optional[datetime] = None) -> str:
        iso = (now or utc_now()).astimezone(timezone.utc).isocalendar()
        return "{}-W{:02d}".format(iso[0], iso[1])

    def _roll_reverse_counters(self) -> None:
        day = self._reverse_day_key()
        week = self._reverse_week_key()
        if self._reverse_state.get("day") != day:
            self._reverse_state["day"] = day
            self._reverse_state["day_orders"] = 0
        if self._reverse_state.get("week") != week:
            self._reverse_state["week"] = week
            self._reverse_state["week_spend"] = 0.0
            self._reverse_state["week_orders"] = 0
            self._reverse_state["week_wins"] = 0

    def _reverse_budget_available(self, cfg: dict[str, Any]) -> tuple[bool, str]:
        """Return (allowed, reason) against the daily and weekly limits.

        A cap of 0 (or less) means unlimited, which is how the paper run is
        configured: it must observe every ticket, not a truncated sample.
        """

        self._roll_reverse_counters()
        daily_cap = int(cfg.get("reverse_daily_order_cap") or 0)
        weekly_cap = float(cfg.get("reverse_weekly_spend_cap") or 0.0)
        if daily_cap > 0 and int(self._reverse_state.get("day_orders") or 0) >= daily_cap:
            return False, "reverse_daily_cap"
        if weekly_cap > 0 and float(self._reverse_state.get("week_spend") or 0.0) + float(
            cfg.get("reverse_order_usdc") or 1.0
        ) > weekly_cap + 1e-9:
            return False, "reverse_weekly_cap"
        return True, ""

    def _diurnal_seen_path(self) -> Path:
        return self.data_dir / "diurnal_seen.json"

    def _load_diurnal_seen(self) -> None:
        """Books we already bought or skipped stay ineligible across restarts."""

        stored = load_json(self._diurnal_seen_path(), default=[])
        if isinstance(stored, list):
            self._diurnal_seen_tokens.update(str(item) for item in stored if item)
        self._diurnal_seen_tokens.update(self._diurnal_taken_tokens)

    def _remember_diurnal_book(self, keys: set[str]) -> None:
        fresh = {str(key) for key in keys if key and key not in self._diurnal_seen_tokens}
        if not fresh and keys <= self._diurnal_seen_tokens:
            self._persist_diurnal_seen()
            return
        self._diurnal_seen_tokens.update(fresh)
        self._persist_diurnal_seen()

    def _forget_diurnal_book(self, keys: set[str]) -> None:
        """Drop a sighting when no order was submitted, so a later scan can still buy."""

        dropped = {str(key) for key in keys if key in self._diurnal_seen_tokens}
        if not dropped:
            return
        self._diurnal_seen_tokens.difference_update(dropped)
        self._persist_diurnal_seen()

    def _persist_diurnal_seen(self) -> None:
        try:
            write_json_atomic(self._diurnal_seen_path(), sorted(self._diurnal_seen_tokens))
        except OSError:
            return

    def _sweep_tail_log_path(self) -> Path:
        return self.data_dir / "sweep_tail_opportunities.jsonl"

    def _load_sweep_tail_seen(self) -> None:
        """Remember sweep-tail events so resolutions survive signal loss."""

        path = self._sweep_tail_log_path()
        try:
            handle = path.open("r", encoding="utf-8")
        except OSError:
            return
        with handle:
            for line in handle:
                if not line.strip():
                    continue
                try:
                    record = json.loads(line)
                except ValueError:
                    continue
                if not isinstance(record, dict):
                    continue
                event_id = str(record.get("event_group_id") or "")
                leader_outcome = str(record.get("leader_outcome") or "")
                self._jsonl_key_cache.setdefault(str(path), set()).add(
                    _sweep_tail_log_key(record)
                )
                if event_id:
                    self._sweep_tail_seen_groups.add(event_id)
                if event_id and leader_outcome:
                    self._sweep_tail_leaders.setdefault(event_id, set()).add(leader_outcome)

    def _catalog_path(self) -> Path:
        return self.data_dir / "weather_catalog.json"

    def _hydrate_last_result(self) -> None:
        if self.fixture:
            return
        latest_path = self.data_dir / "latest.json"
        try:
            if latest_path.stat().st_size > 12_000_000:
                return
        except OSError:
            return
        latest = load_json(latest_path, default={})
        if not isinstance(latest, dict):
            return
        groups = latest.get("event_groups")
        if not isinstance(groups, list) or not groups:
            return
        latest.pop("source_evidence", None)
        self.last_result = latest
        self.last_scan_at = str((latest.get("summary") or {}).get("scanned_at") or "")
        self._extrema = extrema_from_rows(latest.get("rows") or [])

    def _hydrate_taken(self) -> None:
        path = self.data_dir / "orders.jsonl"
        if not path.is_file():
            return
        try:
            with path.open("r", encoding="utf-8") as handle:
                for line in handle:
                    if not line.strip():
                        continue
                    try:
                        record = json.loads(line)
                    except ValueError:
                        continue
                    order_type = str(record.get("order_type") or "FAK").upper()
                    token_id = str(record.get("token_id") or "")
                    if order_type == "CANCEL":
                        status = str(record.get("status") or "")
                        if record.get("ok") and status in {
                            "cancelled",
                            "canceled",
                            "simulated_cancel",
                        }:
                            info = self._open_limit_orders.pop(token_id, {})
                            keys = set(info.get("keys") or [])
                            if token_id:
                                keys.add(token_id)
                            event_id = str(record.get("event_group_id") or info.get("event_group_id") or "")
                            outcome = str(record.get("target_outcome") or info.get("target_outcome") or "")
                            if event_id and outcome:
                                keys.add(event_id + "|" + outcome)
                            self._limit_taken_tokens.difference_update(keys)
                        continue
                    keys = _fill_keys(record)
                    if not keys:
                        continue
                    if order_type == "GTC":
                        self._limit_taken_tokens.update(keys)
                        if token_id and not record.get("dry_run"):
                            self._open_limit_orders[token_id] = {
                                "order_id": _exchange_order_id(record),
                                "keys": keys,
                                "event_group_id": record.get("event_group_id"),
                                "target_outcome": record.get("target_outcome"),
                            }
                    elif str(record.get("reason") or "") in DIURNAL_REASONS:
                        self._diurnal_taken_tokens.update(keys)
                    elif str(record.get("reason") or "") in SWEEP_TAIL_REASONS:
                        self._sweep_tail_taken_tokens.update(keys)
                    else:
                        self._taken_tokens.update(keys)
        except OSError:
            return

    def _disk_market_rows(self) -> list[dict[str, Any]]:
        if self.markets_file and Path(self.markets_file).is_file():
            return load_market_rows(str(self.markets_file))
        snapshot = self.data_dir / "market_snapshot.json"
        if snapshot.is_file():
            return load_market_rows(str(snapshot))
        return []

    def _disk_catalog_age_s(self) -> Optional[float]:
        """Age of the on-disk weather catalog, or None when it has no stamp."""

        payload = load_json(self._catalog_path(), default={})
        if not isinstance(payload, dict):
            return None
        stamp = parse_time(str(payload.get("fetched_at") or ""))
        if stamp is None:
            return None
        return (datetime.now(timezone.utc) - stamp.astimezone(timezone.utc)).total_seconds()

    def _ensure_catalog_from_disk(self) -> None:
        if not self._all_catalog_groups:
            self._all_catalog_groups = self._load_catalog_from_disk()

    def _horizon_now(self) -> datetime:
        return datetime.now(timezone.utc)

    def _scan_now(self) -> datetime:
        if self.fixture:
            return datetime(2026, 9, 5, 1, tzinfo=timezone.utc)
        return datetime.now(timezone.utc)

    def _apply_horizon_to_catalog(self) -> list[dict[str, Any]]:
        self.catalog_groups = filter_catalog_groups_in_horizon(
            self._all_catalog_groups,
            now=self._horizon_now(),
            past_hours=self.horizon_hours,
            future_hours=self.horizon_hours,
        )
        return self.catalog_groups

    def _load_catalog_from_disk(self) -> list[dict[str, Any]]:
        payload = load_json(self._catalog_path(), default={})
        groups = payload.get("event_groups") if isinstance(payload, dict) else []
        return [item for item in groups if isinstance(item, dict)] if isinstance(groups, list) else []

    def _write_weather_catalog(
        self,
        events: list[dict[str, Any]],
        rows: list[dict[str, Any]],
    ) -> list[dict[str, Any]]:
        groups = catalog_event_groups(events)
        counts: dict[str, int] = {}
        for group in groups:
            kind = str(group.get("metric") or "other")
            counts[kind] = counts.get(kind, 0) + 1
        write_json_atomic(
            self._catalog_path(),
            {
                "fetched_at": datetime.now(timezone.utc).isoformat(),
                "source": "gamma-events-weather",
                "event_count": len(events),
                "market_count": len(rows),
                "kind_counts": counts,
                "horizon_hours": self.horizon_hours,
                "event_groups": groups,
            },
        )
        return groups

    def _load_markets(self) -> list[dict[str, Any]]:
        now = time.time()
        catalog_stale = (now - self._catalog_at) >= self.catalog_ttl_s or not self._all_catalog_groups
        rows: list[dict[str, Any]] = []
        if self.sync_enabled and catalog_stale:
            self._ensure_catalog_from_disk()
            disk_rows = self._disk_market_rows()
            # First process start: use the on-disk snapshot immediately so the
            # board is not blocked on a Gamma timeout. The catalog timestamp,
            # not the boot time, decides when it counts as stale again, so a
            # snapshot left behind by a failed sync is retried on the next scan
            # instead of being trusted for a full TTL.
            if self._catalog_at <= 0.0 and (disk_rows or self._all_catalog_groups):
                rows = disk_rows
                disk_age_s = self._disk_catalog_age_s()
                self._catalog_at = (
                    now - self.catalog_ttl_s
                    if disk_age_s is None
                    else now - max(0.0, disk_age_s)
                )
            else:
                try:
                    events = GammaClient(http=self.http).list_events(tag_slug="weather", max_pages=20)
                    rows = flatten_event_markets(events)
                    self._all_catalog_groups = self._write_weather_catalog(events, rows)
                    self._catalog_at = now
                    write_json_atomic(self.data_dir / "market_snapshot.json", snapshot_payload(rows))
                    self._gamma_sync_error = ""
                except Exception as exc:  # noqa: BLE001
                    self._gamma_sync_error = str(exc)
                    self._ensure_catalog_from_disk()
                    rows = self._disk_market_rows()
                    if not rows and not self._all_catalog_groups:
                        raise
                    # Retry the sync on the next scan instead of backing off for
                    # a full TTL: stale rows mean stale markets and no trades.
                    disk_age_s = self._disk_catalog_age_s()
                    retry_after_s = max(
                        self.catalog_retry_s,
                        0.0 if disk_age_s is None else disk_age_s,
                    )
                    self._catalog_at = now - retry_after_s
        else:
            self._ensure_catalog_from_disk()
            if self._all_catalog_groups and not self._catalog_at:
                self._catalog_at = now
            rows = self._disk_market_rows()
        if self.fixture:
            return rows
        self._apply_horizon_to_catalog()
        return filter_market_rows_in_horizon(
            rows,
            now=self._horizon_now(),
            past_hours=self.horizon_hours,
            future_hours=self.horizon_hours,
        )

    def _load_rules(self, markets: Optional[list] = None):
        operator = []
        if self.rules_file and self.rules_file.is_file():
            try:
                operator = load_rules(self.rules_file)
            except (OSError, ValueError, RuleError) as exc:
                raise RuleError("cannot load rules: {}".format(exc)) from exc
        if self.fixture:
            return operator
        discovered = discover_rules(markets or [])
        generated_rows = discovered.get("generated_rules") or []
        write_json_atomic(
            self.data_dir / "rules.auto.json",
            {
                "generated_at": datetime.now(timezone.utc).isoformat(),
                "summary": discovered.get("summary") or {},
                "review": discovered.get("review") or [],
                "rules": generated_rows,
            },
        )
        auto = []
        for row in generated_rows:
            try:
                auto.append(parse_rule(row))
            except RuleError:
                continue
        merged = {rule.market_id: rule for rule in auto}
        for rule in operator:
            merged[rule.market_id] = rule
        rules = list(merged.values())
        if self.fixture:
            return rules
        now = self._horizon_now()
        return [
            rule
            for rule in rules
            if observation_in_horizon(
                str(rule.observation_start or "")[:10],
                rule.timezone,
                now=now,
                past_hours=self.horizon_hours,
                future_hours=self.horizon_hours,
            )
        ]

    def _load_books(self) -> Optional[dict[str, Any]]:
        if not self.books_file or not self.books_file.is_file():
            return None
        payload = load_json(self.books_file, default={})
        if not isinstance(payload, dict):
            return {}
        if self.fixture:
            # Fixture books are replay inputs without an exchange capture
            # clock. Stamp them at load time so the normal book TTL gate is
            # still applied to every subsequent scan.
            stamp = self._scan_now().isoformat()
            return {
                str(token_id): (
                    {**book, "fetched_at": stamp}
                    if isinstance(book, dict) and not book.get("fetched_at")
                    else book
                )
                for token_id, book in payload.items()
            }
        return payload

    def _rotate_jsonl(self, path: Path, *, limit_bytes: int = 32 * 1024 * 1024) -> None:
        if path.is_file() and path.stat().st_size > limit_bytes:
            rotated = path.with_name(path.name + ".old")
            try:
                path.replace(rotated)
                self._jsonl_key_cache.pop(str(path), None)
            except OSError:
                try:
                    path.unlink()
                    self._jsonl_key_cache.pop(str(path), None)
                except OSError:
                    pass

    def _cleanup_stamp_path(self) -> Path:
        return self.data_dir / ".cleanup_at"

    def _read_cleanup_stamp(self) -> float:
        path = self._cleanup_stamp_path()
        if not path.is_file():
            return 0.0
        try:
            raw = path.read_text(encoding="utf-8").strip()
            if not raw:
                return 0.0
            # Stamp file may include an ISO comment on a second line.
            text = raw.splitlines()[0].strip()
            try:
                return float(text)
            except ValueError:
                stamp = parse_time(text)
                if stamp is None:
                    return 0.0
                return stamp.timestamp()
        except OSError:
            return 0.0

    def _write_cleanup_stamp(self, when: Optional[float] = None) -> None:
        stamp = float(when if when is not None else time.time())
        try:
            self._cleanup_stamp_path().write_text(
                "{}\n{}".format(stamp, datetime.fromtimestamp(stamp, tz=timezone.utc).isoformat()),
                encoding="utf-8",
            )
        except OSError:
            pass
        self._last_data_cleanup_at = stamp

    def _maybe_cleanup_data_dir(self, *, force: bool = False) -> dict[str, Any]:
        """Drop rotated logs and truncate bulky jsonl every 36 hours.

        Keeps orders.jsonl, rules, catalog, market snapshot and latest board
        snapshot so trading hydrate and the UI still work after cleanup.
        """

        if self.fixture:
            return {"ok": True, "skipped": "fixture"}
        now = time.time()
        last = self._last_data_cleanup_at or self._read_cleanup_stamp()
        if not force and last > 0.0 and (now - last) < self._data_cleanup_interval_s:
            return {"ok": True, "skipped": "not_due", "last_cleanup_at": last}
        removed: list[str] = []
        truncated: list[str] = []
        freed = 0
        try:
            for path in sorted(self.data_dir.iterdir()):
                if not path.is_file():
                    continue
                name = path.name
                if name in {
                    ".cleanup_at",
                    "orders.jsonl",
                    "health.json",
                    "latest.json",
                    "diurnal_seen.json",
                    "sweep_tail_opportunities.jsonl",
                    "reverse_opportunities.jsonl",
                    "forward_paper.jsonl",
                }:
                    continue
                if name.endswith(_DATA_CLEANUP_DELETE_SUFFIXES) or name.endswith(".jsonl.old"):
                    try:
                        size = path.stat().st_size
                        path.unlink()
                        removed.append(name)
                        freed += size
                    except OSError:
                        continue
            for name in _DATA_CLEANUP_TRUNCATE:
                path = self.data_dir / name
                if not path.is_file():
                    continue
                try:
                    size = path.stat().st_size
                    if size <= 0:
                        continue
                    path.write_text("", encoding="utf-8")
                    truncated.append(name)
                    freed += size
                    self._jsonl_key_cache.pop(str(path), None)
                except OSError:
                    continue
            # Drop stale HTTP payloads from RAM as part of the same budget.
            adapter = getattr(self.scanner, "source_adapter", None)
            if adapter is not None:
                with getattr(adapter, "_http_lock", threading.Lock()):
                    cache = getattr(adapter, "_http_cache", None)
                    fail = getattr(adapter, "_http_fail", None)
                    if isinstance(cache, dict):
                        cache.clear()
                    if isinstance(fail, dict):
                        fail.clear()
            self._series_index = None
            self._write_cleanup_stamp(now)
            report = {
                "ok": True,
                "removed": removed,
                "truncated": truncated,
                "freed_bytes": freed,
                "cleaned_at": datetime.fromtimestamp(now, tz=timezone.utc).isoformat(),
            }
            print(
                "DATA CLEANUP removed={} truncated={} freed_mb={:.1f}".format(
                    len(removed),
                    len(truncated),
                    freed / (1024 * 1024),
                ),
                flush=True,
            )
            return report
        except Exception as exc:  # noqa: BLE001
            return {"ok": False, "error": str(exc)}

    def _persist_sweep_tail(self, result: dict[str, Any]) -> None:
        """Persist each 99/1 sweep-tail signal and its eventual resolution."""

        from .env import trading_config

        cfg = trading_config()
        stamp = str((result.get("summary") or {}).get("scanned_at") or "")
        rows = [row for row in result.get("rows") or [] if isinstance(row, dict)]
        groups: dict[str, list[dict[str, Any]]] = {}
        for row in rows:
            sweep = row.get("sweep_tail")
            if not isinstance(sweep, dict):
                continue
            event_id = str(row.get("event_group_id") or "")
            if event_id:
                groups.setdefault(event_id, []).append(row)

        opportunity_rows: list[dict[str, Any]] = []
        execution_rows: list[dict[str, Any]] = []
        for event_id, group_rows in groups.items():
            sweep = group_rows[0].get("sweep_tail")
            if not isinstance(sweep, dict):
                continue
            leader_outcome = str(sweep.get("leader_outcome") or "")
            intended_orders = []
            for leg in sweep.get("legs") or []:
                if not isinstance(leg, dict):
                    continue
                is_leader = str(leg.get("outcome") or "") == leader_outcome
                intended_orders.append(
                    {
                        "market_id": leg.get("market_id"),
                        "outcome": leg.get("outcome"),
                        "trade_side": "YES" if is_leader else "NO",
                        "token_id": leg.get("yes_token_id")
                        if is_leader
                        else leg.get("no_token_id"),
                        "price_limit": float(cfg.get("max_ask") or 0.995),
                    }
                )
            order_by_market = {
                str(order.get("market_id") or ""): order
                for order in intended_orders
            }
            execution_orders = []
            for row in group_rows:
                market_id = str(row.get("market_id") or "")
                order = order_by_market.get(market_id)
                if order is None:
                    continue
                token_id = str(
                    row.get("book_token_id")
                    or row.get("winning_token_id")
                    or order.get("token_id")
                    or ""
                )
                economics = row.get("economics") if isinstance(row.get("economics"), dict) else {}
                book = row.get("book") if isinstance(row.get("book"), dict) else {}
                execution_orders.append(
                    {
                        "market_id": order.get("market_id"),
                        "outcome": order.get("outcome"),
                        "trade_side": order.get("trade_side"),
                        "token_id": token_id,
                        "price_limit": order.get("price_limit"),
                        "status": row.get("status"),
                        "reason": row.get("reason"),
                        "best_ask": economics.get("best_ask"),
                        "execution_price": economics.get("execution_price"),
                        "execution_shares": economics.get("execution_shares"),
                        "worst_price": economics.get("worst_price"),
                        "ask_depth_at_limit": economics.get("ask_depth_at_limit"),
                        "book_age_s": economics.get("book_age_s"),
                        "book_fetched_at": book.get("fetched_at"),
                        "book_missing": bool(book.get("book_missing")),
                        "tick_size": economics.get("tick_size") or book.get("tick_size"),
                        "min_order_size": economics.get("min_order_size") or book.get("min_order_size"),
                    }
                )
            order_opportunities = [
                item
                for item in execution_orders
                if item.get("status") == "opportunity"
            ]
            blocked_reasons: dict[str, int] = {}
            for item in execution_orders:
                if item.get("status") == "opportunity":
                    continue
                reason = str(item.get("reason") or item.get("status") or "unknown")
                blocked_reasons[reason] = blocked_reasons.get(reason, 0) + 1
            execution_summary = {
                "record_type": "execution",
                "scan_at": stamp,
                "event_group_id": event_id,
                "leader_outcome": leader_outcome,
                "leader_yes_probability": sweep.get("leader_yes_probability"),
                "loser_max_yes_probability": sweep.get("loser_max_yes_probability"),
                "leg_count": sweep.get("leg_count"),
                "has_order_opportunity": bool(order_opportunities),
                "executable_order_count": len(order_opportunities),
                "required_order_count": len(execution_orders),
                "missing_order_count": len(execution_orders) - len(order_opportunities),
                "full_group_executable": bool(execution_orders)
                and len(order_opportunities) == len(execution_orders),
                "blocked_reason_counts": blocked_reasons,
                "order_opportunities": order_opportunities,
                "execution_orders": execution_orders,
            }
            execution_rows.append(execution_summary)
            opportunity_rows.append(
                {
                    "record_type": "opportunity",
                    "scan_at": stamp,
                    "event_group_id": event_id,
                    "leader_outcome": leader_outcome,
                    "leader_market_id": sweep.get("leader_market_id"),
                    "leader_yes_probability": sweep.get("leader_yes_probability"),
                    "leader_no_probability": sweep.get("leader_no_probability"),
                    "loser_max_yes_probability": sweep.get("loser_max_yes_probability"),
                    "leg_count": sweep.get("leg_count"),
                    "leader_min": sweep.get("leader_min"),
                    "loser_max": sweep.get("loser_max"),
                    "legs": sweep.get("legs") or [],
                    "intended_orders": intended_orders,
                    "has_order_opportunity": bool(order_opportunities),
                    "executable_order_count": len(order_opportunities),
                    "required_order_count": len(execution_orders),
                    "missing_order_count": len(execution_orders) - len(order_opportunities),
                    "full_group_executable": bool(execution_orders)
                    and len(order_opportunities) == len(execution_orders),
                    "blocked_reason_counts": blocked_reasons,
                    "order_opportunities": order_opportunities,
                    "rows": [_slim_row(row) for row in group_rows],
                    "dry_run": not (
                        bool(cfg.get("live_orders")) and bool(cfg.get("sweep_tail_orders"))
                    ),
                }
            )
            self._sweep_tail_seen_groups.add(event_id)
            if leader_outcome:
                self._sweep_tail_leaders.setdefault(event_id, set()).add(leader_outcome)

        if opportunity_rows:
            path = self._sweep_tail_log_path()
            append_jsonl_dedup(
                path,
                opportunity_rows,
                key_fn=_sweep_tail_log_key,
                known_keys=self._jsonl_key_cache.setdefault(str(path), set()),
                key_cache=self._jsonl_key_cache,
            )

        if execution_rows:
            path = self._sweep_tail_log_path()
            append_jsonl_dedup(
                path,
                execution_rows,
                key_fn=_sweep_tail_log_key,
                known_keys=self._jsonl_key_cache.setdefault(str(path), set()),
                key_cache=self._jsonl_key_cache,
            )

        final_rows_by_event: dict[str, dict[str, Any]] = {}
        for row in rows:
            observation = row.get("observation")
            if not isinstance(observation, dict):
                continue
            if str(observation.get("status") or "") != "final":
                continue
            event_id = str(row.get("event_group_id") or "")
            if event_id and event_id not in final_rows_by_event:
                final_rows_by_event[event_id] = row

        resolution_rows: list[dict[str, Any]] = []
        for event_id in self._sweep_tail_seen_groups:
            row = final_rows_by_event.get(event_id)
            if row is None:
                continue
            observation = row.get("observation") or {}
            rule = row.get("rule") if isinstance(row.get("rule"), dict) else {}
            buckets = [
                parse_bucket(item)
                for item in rule.get("buckets") or []
                if isinstance(item, dict)
            ]
            final_bucket = bucket_for_value(
                observation.get("value"),
                buckets,
                rounding=str(rule.get("rounding") or "whole_degree_as_published"),
            )
            for leader_outcome in sorted(self._sweep_tail_leaders.get(event_id, set())):
                resolution_rows.append(
                    {
                        "record_type": "resolution",
                        "scan_at": stamp,
                        "event_group_id": event_id,
                        "leader_outcome": leader_outcome,
                        "final_value": observation.get("value"),
                        "final_bucket_outcome": final_bucket.outcome if final_bucket else None,
                        "observation_status": observation.get("status"),
                        "source_timestamp": observation.get("source_timestamp"),
                        "observed_at": observation.get("observed_at"),
                    }
                )
        if resolution_rows:
            path = self._sweep_tail_log_path()
            append_jsonl_dedup(
                path,
                resolution_rows,
                key_fn=_sweep_tail_log_key,
                known_keys=self._jsonl_key_cache.setdefault(str(path), set()),
                key_cache=self._jsonl_key_cache,
            )

    def _persist_reverse(self, result: dict[str, Any]) -> None:
        """Append reverse-only signals and final buckets to their own log.

        ``candidates.jsonl`` is truncated by the data-cleanup job, so the paper
        ledger needs an append-only file. Every opportunity keeps the exact
        ticket we would have bought (token, price, shares), and every event
        that reaches a final source bucket gets one resolution row, which is
        enough to replay the run and score it against Gamma.
        """

        stamp = str((result.get("summary") or {}).get("scanned_at") or "")
        rows = [row for row in result.get("rows") or [] if isinstance(row, dict)]
        opportunities: list[dict[str, Any]] = []
        resolutions: list[dict[str, Any]] = []
        seen_resolution: set[str] = set()
        for row in rows:
            economics = row.get("economics") if isinstance(row.get("economics"), dict) else {}
            observation = row.get("observation") if isinstance(row.get("observation"), dict) else {}
            event_id = str(row.get("event_group_id") or "")
            if row.get("reverse") and row.get("status") == "opportunity":
                opportunities.append(
                    {
                        "record_type": "opportunity",
                        "scan_at": stamp,
                        "event_group_id": event_id,
                        "market_id": row.get("market_id"),
                        "outcome": str(
                            row.get("target_outcome") or row.get("matched_outcome") or ""
                        ),
                        "trade_side": row.get("trade_side"),
                        "token_id": row.get("book_token_id") or row.get("winning_token_id"),
                        "forward_token_id": row.get("forward_token_id"),
                        "forward_trade_side": row.get("forward_trade_side"),
                        "forward_reason": row.get("forward_reason"),
                        "reason": row.get("reason"),
                        "source_status": row.get("source_status"),
                        "best_ask": economics.get("best_ask"),
                        "execution_price": economics.get("execution_price"),
                        "execution_shares": economics.get("execution_shares"),
                        "notional_usdc": economics.get("notional_usdc"),
                        "ask_depth_usdc": economics.get("ask_depth_usdc"),
                        "tick_size": economics.get("tick_size"),
                        "evidence_hash": observation.get("evidence_hash"),
                    }
                )
            if event_id and str(observation.get("status") or "") == "final":
                evidence = str(
                    observation.get("evidence_hash")
                    or observation.get("observed_at")
                    or observation.get("source_timestamp")
                    or ""
                )
                key = event_id + "|" + evidence
                if key in seen_resolution:
                    continue
                seen_resolution.add(key)
                resolutions.append(
                    {
                        "record_type": "resolution",
                        "scan_at": stamp,
                        "event_group_id": event_id,
                        "final_value": observation.get("value"),
                        "final_bucket": row.get("matched_outcome"),
                        "source_status": observation.get("status"),
                        "source_timestamp": observation.get("source_timestamp"),
                        "observed_at": observation.get("observed_at"),
                        "evidence_hash": observation.get("evidence_hash"),
                        "unit": observation.get("unit"),
                        "metric": observation.get("aggregation"),
                    }
                )
        path = self.data_dir / "reverse_opportunities.jsonl"
        if opportunities:
            append_jsonl_dedup(
                path,
                opportunities,
                key_fn=lambda item: "|".join(
                    str(item.get(key) or "")
                    for key in ("event_group_id", "token_id", "evidence_hash", "best_ask")
                ),
                known_keys=self._jsonl_key_cache.get(str(path)),
                key_cache=self._jsonl_key_cache,
            )
        if resolutions:
            append_jsonl_dedup(
                path,
                resolutions,
                key_fn=lambda item: "|".join(
                    str(item.get(key) or "")
                    for key in ("event_group_id", "record_type", "evidence_hash")
                ),
                known_keys=self._jsonl_key_cache.get(str(path)),
                key_cache=self._jsonl_key_cache,
            )

    def _persist_forward_paper(self, result: dict[str, Any]) -> None:
        """Paper-only forward twin: what the old strategy would have bought.

        Same evidence, same instant as the reverse ticket, so forward failure
        and reverse profit can be scored per path from one run.
        """

        stamp = str((result.get("summary") or {}).get("scanned_at") or "")
        rows = [row for row in result.get("rows") or [] if isinstance(row, dict)]
        opportunities: list[dict[str, Any]] = []
        resolutions: list[dict[str, Any]] = []
        seen_resolution: set[str] = set()
        for row in rows:
            if not row.get("paper_forward"):
                continue
            economics = row.get("economics") if isinstance(row.get("economics"), dict) else {}
            observation = row.get("observation") if isinstance(row.get("observation"), dict) else {}
            event_id = str(row.get("event_group_id") or "")
            if row.get("status") == "paper_opportunity":
                opportunities.append(
                    {
                        "record_type": "opportunity",
                        "scan_at": stamp,
                        "event_group_id": event_id,
                        "market_id": row.get("market_id"),
                        "outcome": str(
                            row.get("target_outcome") or row.get("matched_outcome") or ""
                        ),
                        "trade_side": row.get("trade_side"),
                        "token_id": row.get("book_token_id") or row.get("winning_token_id"),
                        "reason": row.get("reason"),
                        "source_status": row.get("source_status"),
                        "best_ask": economics.get("best_ask"),
                        "execution_price": economics.get("execution_price"),
                        "execution_shares": economics.get("execution_shares"),
                        "notional_usdc": economics.get("notional_usdc"),
                        "edge": economics.get("net_edge"),
                        "paper_synthetic": bool(economics.get("paper_synthetic")),
                        "ask_depth_usdc": economics.get("ask_depth_at_limit"),
                        "tick_size": economics.get("tick_size"),
                        "evidence_hash": observation.get("evidence_hash"),
                    }
                )
            elif row.get("status") == "no_trade":
                opportunities.append(
                    {
                        "record_type": "rejected",
                        "scan_at": stamp,
                        "event_group_id": event_id,
                        "market_id": row.get("market_id"),
                        "outcome": str(
                            row.get("target_outcome") or row.get("matched_outcome") or ""
                        ),
                        "trade_side": row.get("trade_side"),
                        "token_id": row.get("book_token_id") or row.get("winning_token_id"),
                        "reason": row.get("reason"),
                        "source_status": row.get("source_status"),
                        "evidence_hash": observation.get("evidence_hash"),
                    }
                )
            if event_id and str(observation.get("status") or "") == "final":
                evidence = str(
                    observation.get("evidence_hash")
                    or observation.get("observed_at")
                    or observation.get("source_timestamp")
                    or ""
                )
                key = event_id + "|" + evidence
                if key in seen_resolution:
                    continue
                seen_resolution.add(key)
                resolutions.append(
                    {
                        "record_type": "resolution",
                        "scan_at": stamp,
                        "event_group_id": event_id,
                        "final_value": observation.get("value"),
                        "final_bucket": row.get("matched_outcome"),
                        "source_status": observation.get("status"),
                        "source_timestamp": observation.get("source_timestamp"),
                        "observed_at": observation.get("observed_at"),
                        "evidence_hash": observation.get("evidence_hash"),
                        "metric": observation.get("aggregation"),
                    }
                )
        path = self.data_dir / "forward_paper.jsonl"
        if opportunities:
            append_jsonl_dedup(
                path,
                opportunities,
                key_fn=lambda item: "|".join(
                    str(item.get(key) or "")
                    for key in ("event_group_id", "token_id", "evidence_hash", "best_ask")
                ),
                known_keys=self._jsonl_key_cache.get(str(path)),
                key_cache=self._jsonl_key_cache,
            )
        if resolutions:
            append_jsonl_dedup(
                path,
                resolutions,
                key_fn=lambda item: "|".join(
                    str(item.get(key) or "")
                    for key in ("event_group_id", "record_type", "evidence_hash")
                ),
                known_keys=self._jsonl_key_cache.get(str(path)),
                key_cache=self._jsonl_key_cache,
            )

    def _persist(self, result: dict[str, Any]) -> None:
        stamp = (result.get("summary") or {}).get("scanned_at") or datetime.now(timezone.utc).isoformat()
        evidence = list(result.pop("source_evidence", []) or [])
        latest_path = self.data_dir / "latest.json"
        now_mono = time.monotonic()
        if self._latest_persist_at <= 0.0 or now_mono - self._latest_persist_at >= self.latest_persist_interval_s:
            write_json_atomic(latest_path, result)
            self._latest_persist_at = now_mono
        write_json_atomic(
            self.data_dir / "health.json",
            {
                "ok": not bool(self.last_error),
                "running": self.running,
                "ticks": self.ticks,
                "last_scan_at": stamp,
                "last_error": self.last_error,
                "dry_run": self.dry_run,
            },
            indent=2,
        )
        rows = result.get("rows") or []
        scan_path = self.data_dir / "scan.jsonl"
        self._rotate_jsonl(scan_path)
        append_jsonl_dedup(
            scan_path,
            [
                {"scan_at": stamp, **row}
                for row in rows
                if row.get("status") not in {"waiting"}
            ],
            key_fn=lambda row: json.dumps(
                {
                    "market_id": row.get("market_id"),
                    "rule_version": row.get("rule_version"),
                    "status": row.get("status"),
                    "evidence": (row.get("observation") or {}).get("evidence_hash"),
                    "book": (row.get("book") or {}).get("fetched_at"),
                },
                sort_keys=True,
            ),
            known_keys=self._jsonl_key_cache.get(str(scan_path)),
            key_cache=self._jsonl_key_cache,
        )
        candidates_path = self.data_dir / "candidates.jsonl"
        append_jsonl_dedup(
            candidates_path,
            [
                {"scan_at": stamp, **row}
                for row in rows
                if row.get("status") == "opportunity"
            ],
            key_fn=lambda row: json.dumps(
                {
                    "market_id": row.get("market_id"),
                    "rule_version": row.get("rule_version"),
                    "evidence": (row.get("observation") or {}).get("evidence_hash"),
                    "execution_price": (row.get("economics") or {}).get("execution_price"),
                },
                sort_keys=True,
            ),
            known_keys=self._jsonl_key_cache.get(str(candidates_path)),
            key_cache=self._jsonl_key_cache,
        )
        self._persist_sweep_tail(result)
        self._persist_reverse(result)
        self._persist_forward_paper(result)
        source_path = self.data_dir / "source_observations.jsonl"
        self._rotate_jsonl(source_path)
        append_jsonl_dedup(
            source_path,
            [{"scan_at": stamp, **item} for item in evidence],
            key_fn=lambda row: "{}|{}|{}".format(
                row.get("event_group_id"), row.get("evidence_hash"), row.get("source_timestamp")
            ),
            known_keys=self._jsonl_key_cache.get(str(source_path)),
            key_cache=self._jsonl_key_cache,
        )
        watch_path = self.data_dir / "synoptic_watch.jsonl"
        adapter = getattr(self.scanner, "source_adapter", None)
        watch_rows = adapter.drain_synoptic_watch() if adapter is not None else []
        append_jsonl_dedup(
            watch_path,
            watch_rows,
            key_fn=lambda row: "{}|{}".format(row.get("station_id"), row.get("obs_timestamp")),
            known_keys=self._jsonl_key_cache.get(str(watch_path)),
            key_cache=self._jsonl_key_cache,
        )
        self._series_index = None

    def scan_once(self) -> dict[str, Any]:
        self.scan_in_progress = True
        try:
            return self._scan_once()
        finally:
            self.scan_in_progress = False

    def _scan_once(self) -> dict[str, Any]:
        scan_started = time.monotonic()
        try:
            raw_markets = self._load_markets()
            markets = weather_markets(raw_markets)
        except Exception as exc:  # noqa: BLE001
            with self.lock:
                self.last_error = str(exc)
                self.last_scan_at = datetime.now(timezone.utc).isoformat()
            self._publish("health_update", self.status())
            raise
        try:
            rules = self._load_rules(markets)
            books = self._load_books()
        except Exception as exc:  # noqa: BLE001
            with self.lock:
                self.last_error = str(exc)
                self.last_scan_at = datetime.now(timezone.utc).isoformat()
            self._publish("health_update", self.status())
            raise
        with self.lock:
            previous_extrema = dict(self._extrema)
            previous_books = (self.last_result or {}).get("books")
        display_books = previous_books if isinstance(previous_books, dict) else None
        scan_now = self._scan_now()
        result = self.scanner.scan(
            markets,
            rules,
            books=books,
            now=scan_now,
            fetch_books=books is None,
            previous_extrema=previous_extrema,
            display_books=display_books,
        )
        result["summary"]["service_scan_s"] = round(time.monotonic() - scan_started, 3)
        result["summary"]["proxy"] = self.http.proxy or "direct"
        result["summary"]["data_dir"] = str(self.data_dir)
        catalog = [] if self.fixture else list(self.catalog_groups)
        if catalog:
            scanned = result.get("event_groups") or []
            merged = merge_event_groups(catalog, scanned)
            catalog_only = max(0, len(merged) - len(scanned))
            result["event_groups"] = merged
            result["summary"]["event_groups"] = len(merged)
            result["summary"]["catalog_events"] = len(catalog)
            result["summary"]["catalog_markets"] = sum(
                int(group.get("market_count") or 0) for group in catalog
            )
            result["summary"]["catalog_only"] = catalog_only
            result["summary"]["review"] = int(result["summary"].get("review") or 0) + catalog_only
            result["summary"]["approved_event_groups"] = len(scanned)
            result["summary"]["horizon_hours"] = self.horizon_hours
            result["summary"]["catalog_events_unfiltered"] = len(self._all_catalog_groups)
        with self.lock:
            self.ticks += 1
            self.last_error = ""
            self.last_scan_at = str((result.get("summary") or {}).get("scanned_at") or "")
            self.last_result = result
            self._extrema = extrema_from_rows(result.get("rows") or [])
        persist_started = time.monotonic()
        self._persist(result)
        result["summary"]["persist_s"] = round(time.monotonic() - persist_started, 3)
        result["summary"]["service_scan_and_persist_s"] = round(time.monotonic() - scan_started, 3)
        self._publish("snapshot", self.board_snapshot())
        self._publish(
            "source_update",
            {
                "scanned_at": self.last_scan_at,
                "event_groups": slim_board_groups(result.get("event_groups") or []),
            },
        )
        candidates = [
            _candidate_view(row)
            for row in result.get("rows") or []
            if isinstance(row, dict) and row.get("status") == "opportunity"
        ]
        self._publish(
            "candidate_update",
            {
                "scanned_at": self.last_scan_at,
                "candidates": candidates,
            },
        )
        # Publish the board first; live cancel/place can take minutes and must
        # not block the next scan interval or SSE refresh.
        result["summary"]["service_total_s"] = round(time.monotonic() - scan_started, 3)
        self._schedule_trading(result)
        return result

    def _schedule_trading(self, result: dict[str, Any]) -> None:
        if self.fixture or self.stop_event.is_set() or not self.running:
            return
        payload = {
            "rows": list(result.get("rows") or []),
            "summary": dict(result.get("summary") or {}),
        }

        def _stopped() -> bool:
            return self.stop_event.is_set() or not self.running

        def runner() -> None:
            if _stopped():
                return
            with self._trade_lock:
                if _stopped():
                    return
                try:
                    exits = (
                        []
                        if self._reverse_mode()
                        else self.dynamic_exit.run_once()
                    )
                    if _stopped():
                        return
                    cancels = self._auto_cancel_stale_limit_orders(payload)
                    if _stopped():
                        return
                    takes = self._auto_take_opportunities(payload)
                    if _stopped():
                        return
                    topups = self._retry_reverse_pending()
                    if _stopped():
                        return
                    limits = self._auto_place_limit_orders(payload)
                    if takes or topups or limits or cancels or exits:
                        self._publish("health_update", self.status())
                except Exception as exc:  # noqa: BLE001
                    with self.lock:
                        self.last_error = "trading:{}".format(exc)
                    self._publish("health_update", self.status())

        prior = self._trade_thread
        if prior is not None and prior.is_alive():
            # Previous cancel/place still running; skip this tick's trading to
            # avoid stacking CLOB storms on top of a slow scan.
            return
        if _stopped():
            return
        thread = threading.Thread(target=runner, name="weather-trade", daemon=True)
        self._trade_thread = thread
        thread.start()

    def _loop(self) -> None:
        while not self.stop_event.is_set():
            try:
                self._maybe_cleanup_data_dir()
                self.scan_once()
            except Exception as exc:
                with self.lock:
                    self.last_error = str(exc)
                    self.last_scan_at = datetime.now(timezone.utc).isoformat()
                self._publish("health_update", self.status())
            if self.stop_event.wait(self.interval_s):
                break
        with self.lock:
            self.running = False
        self._publish("health_update", self.status())

    def start(self, *, scan_now: bool = True) -> dict[str, Any]:
        with self.lock:
            if self.running:
                return self.status()
            self.stop_event.clear()
            self.running = True
            self.thread = threading.Thread(target=self._loop, name="weather-scan", daemon=True)
            self.thread.start()
        if scan_now:
            # The loop performs its own scan; waiting briefly here makes the
            # start endpoint useful for a local operator without blocking long.
            time.sleep(0.02)
        self._publish("health_update", self.status())
        return self.status()

    def stop(self) -> dict[str, Any]:
        self.stop_event.set()
        with self.lock:
            thread = self.thread
            trade = self._trade_thread
            self.running = False
        if thread and thread.is_alive():
            thread.join(timeout=2.0)
        if trade and trade.is_alive():
            # Live cancel/place can take a while; wait longer than the scan
            # thread, but do not block shutdown indefinitely.
            trade.join(timeout=30.0)
        self._publish("health_update", self.status())
        return self.status()

    def snapshot(self) -> dict[str, Any]:
        return self.board_snapshot()

    def current_books(self) -> dict[str, Any]:
        with self.lock:
            books = self.last_result.get("books") or {}
            return books if isinstance(books, dict) else {}

    def board_snapshot(self) -> dict[str, Any]:
        with self.lock:
            result = self.last_result
            return {
                "summary": dict(result.get("summary") or {}),
                "event_groups": slim_board_groups(result.get("event_groups") or []),
                "status": self.status(),
            }

    def overview(self) -> dict[str, Any]:
        with self.lock:
            return {
                "ok": not bool(self.last_error),
                "service": self.status(),
                "summary": dict(self.last_result.get("summary") or {}),
            }

    def events(self, *, status: str = "", query: str = "", limit: int = 200) -> list[dict[str, Any]]:
        with self.lock:
            groups = slim_board_groups(self.last_result.get("event_groups") or [])
        status = status.strip().lower()
        query = query.strip().lower()
        result = []
        for group in groups:
            if status and status not in json.dumps(group, ensure_ascii=False).lower():
                continue
            if query and query not in json.dumps(group, ensure_ascii=False).lower():
                continue
            result.append(group)
        return result[: max(1, min(int(limit), 1000))]

    def _source_series_index(self) -> dict[str, list[dict[str, Any]]]:
        if self._series_index is not None:
            return self._series_index
        index: dict[str, list[dict[str, Any]]] = {}
        path = self.data_dir / "source_observations.jsonl"
        if path.is_file():
            try:
                with path.open("r", encoding="utf-8") as handle:
                    for line in handle:
                        if not line.strip():
                            continue
                        try:
                            row = json.loads(line)
                        except ValueError:
                            continue
                        if not isinstance(row, dict):
                            continue
                        points = row.get("series")
                        if not isinstance(points, list) or not points:
                            points = series_from_raw(row.get("raw"))
                        if not points:
                            continue
                        event_id = str(row.get("event_group_id") or "")
                        if event_id:
                            index[event_id] = points
            except OSError:
                pass
        self._series_index = index
        return index

    def _lookup_source_series(self, group: dict[str, Any]) -> list[dict[str, Any]]:
        if "source_series" in group and isinstance(group.get("source_series"), list):
            return group["source_series"]
        index = self._source_series_index()
        event_id = str(group.get("event_group_id") or "")
        points = index.get(event_id) if event_id else None
        if not isinstance(points, list) or not points:
            return []
        return _series_in_group_window(group, points)

    def event_detail(self, event_group_id: str) -> Optional[dict[str, Any]]:
        wanted = str(event_group_id).strip()
        with self.lock:
            for group in self.last_result.get("event_groups") or []:
                if str(group.get("event_group_id")) != wanted:
                    continue
                item = dict(group)
                item["source_series"] = self._lookup_source_series(item)
                return item
        return None

    def candidates(self, *, limit: int = 200) -> list[dict[str, Any]]:
        with self.lock:
            rows = [
                _candidate_view(row)
                for row in self.last_result.get("rows") or []
                if isinstance(row, dict) and row.get("status") == "opportunity"
            ]
        return rows[: max(1, min(int(limit), 1000))]

    def status(self) -> dict[str, Any]:
        with self.lock:
            summary = self.last_result.get("summary") or {}
            return {
                "module": "weather-board",
                "version": "0.1.0",
                "running": self.running,
                "dry_run": self.dry_run,
                "sync": self.sync_enabled,
                "horizon_hours": self.horizon_hours,
                "interval_s": self.interval_s,
                "ticks": self.ticks,
                "scan_in_progress": self.scan_in_progress,
                "last_scan_at": self.last_scan_at,
                "last_error": self.last_error,
                "data_dir": str(self.data_dir),
                "markets_file": str(self.markets_file) if self.markets_file else "",
                "rules_file": str(self.rules_file) if self.rules_file else "",
                "books_file": str(self.books_file) if self.books_file else "",
                "proxy": self.http.proxy or "direct",
                "circuit": "OPEN" if self.last_error else "CLOSED",
                "gamma_sync_error": self._gamma_sync_error,
                "summary": summary,
                "trading": self.trading_status(),
                "taken_tokens": len(self._taken_tokens),
                "limit_taken_tokens": len(self._limit_taken_tokens),
                "open_limit_orders": len(self._open_limit_orders),
                "dynamic_exit": self.dynamic_exit.snapshot(),
            }

    def trading_status(self) -> dict[str, Any]:
        from .env import public_trading_status

        status = public_trading_status()
        status["taken_tokens"] = len(self._taken_tokens)
        status["sweep_tail_taken_tokens"] = len(self._sweep_tail_taken_tokens)
        status["limit_taken_tokens"] = len(self._limit_taken_tokens)
        status["open_limit_orders"] = len(self._open_limit_orders)
        self._roll_reverse_counters()
        status["reverse_taken_tokens"] = len(self._reverse_taken_tokens)
        status["reverse_pending"] = len(self._reverse_pending)
        status["reverse_day"] = self._reverse_state.get("day")
        status["reverse_day_orders"] = int(self._reverse_state.get("day_orders") or 0)
        status["reverse_week"] = self._reverse_state.get("week")
        status["reverse_week_orders"] = int(self._reverse_state.get("week_orders") or 0)
        status["reverse_week_spend"] = float(self._reverse_state.get("week_spend") or 0.0)
        return status

    def _check_forecast_gate(
        self,
        row: dict[str, Any],
        cfg: dict[str, Any],
        *,
        order_type: str,
        price: Optional[float] = None,
        size: Optional[float] = None,
    ) -> dict[str, Any]:
        """Check every new buy and retain a compact, deduplicated audit record."""

        if not cfg.get("global_forecast_gate", True):
            return {"allowed": True, "reason": "forecast_gate_disabled"}
        rule = row.get("rule") if isinstance(row.get("rule"), dict) else {}
        source = rule.get("source") if isinstance(rule.get("source"), dict) else {}
        observation = row.get("observation") if isinstance(row.get("observation"), dict) else {}
        station = str(source.get("station_id") or observation.get("station_id") or "")
        event_day = str(rule.get("observation_start") or "")[:10]
        now = datetime.now(timezone.utc)
        try:
            forecast = self.scanner.forecast_adapter.daily_forecast(
                station_id=station,
                local_date=event_day,
                timezone_name=str(rule.get("timezone") or ""),
                now=now,
            )
        except Exception as exc:  # noqa: BLE001
            forecast = {"status": "error", "error": str(exc), "fetched_at": now.isoformat()}
        decision = assess_forecast_gate(row, forecast)
        record = {
            "checked_at": now.isoformat(),
            "decision": "allow" if decision["allowed"] else "block",
            "gate_reason": decision["reason"],
            "order_type": order_type,
            "event_group_id": row.get("event_group_id"),
            "market_id": row.get("market_id"),
            "target_outcome": row.get("target_outcome"),
            "trade_side": row.get("trade_side"),
            "order_side": str(row.get("order_side") or "BUY").upper(),
            "strategy_reason": row.get("match_reason") or row.get("reason"),
            "token_id": row.get("book_token_id") or row.get("winning_token_id"),
            "station_id": station,
            "event_date": event_day,
            "price": price,
            "size": size,
            "source_status": observation.get("status"),
            "source_timestamp": observation.get("source_timestamp"),
            "source_evidence_hash": observation.get("evidence_hash"),
            "gate": decision,
        }
        path = self.data_dir / "forecast_gate.jsonl"
        append_jsonl_dedup(
            path,
            [record],
            key_fn=lambda item: json.dumps(
                [
                    item.get("event_group_id"), item.get("market_id"),
                    item.get("trade_side"), item.get("order_side"),
                    item.get("strategy_reason"), item.get("decision"),
                    item.get("gate_reason"), item.get("order_type"),
                    (item.get("gate") or {}).get("observed"),
                    (item.get("gate") or {}).get("predicted_rounded"),
                ],
                separators=(",", ":"),
            ),
            known_keys=self._jsonl_key_cache.get(str(path)),
            key_cache=self._jsonl_key_cache,
        )
        return decision

    def _auto_take_opportunities(self, result: dict[str, Any]) -> list[dict[str, Any]]:
        from .env import trading_config

        cfg = trading_config()
        live_orders = bool(cfg.get("live_orders"))
        sweep_tail_live = bool(cfg.get("live_orders")) and bool(cfg.get("sweep_tail_orders"))
        reverse_live = bool(cfg.get("live_orders")) and bool(cfg.get("reverse_orders"))
        diurnal_live = _diurnal_side_enabled(cfg, {"trade_side": "YES"}) or _diurnal_side_enabled(
            cfg, {"trade_side": "NO"}
        )
        if self.fixture or (not live_orders and not diurnal_live and not sweep_tail_live):
            return []
        takes: list[dict[str, Any]] = []
        seen: set[str] = set()
        # Reverse tickets are ranked cheapest-first so the daily quota buys the
        # highest-multiple names instead of whichever event sorts first.
        reverse_rows: list[dict[str, Any]] = []
        for candidate in result.get("rows") or []:
            if not isinstance(candidate, dict) or candidate.get("status") != "opportunity":
                continue
            if not (
                candidate.get("reverse")
                or str(candidate.get("reason") or "").startswith("reverse_")
            ):
                continue
            economics = candidate.get("economics") if isinstance(candidate.get("economics"), dict) else {}
            reverse_rows.append(
                (float(as_float(economics.get("execution_price")) or 1e9), str(candidate.get("event_group_id") or ""), candidate)
            )
        reverse_rows.sort(key=lambda item: (item[0], item[1]))
        for _price, _event, row in reverse_rows:
            token_id = str(row.get("book_token_id") or row.get("winning_token_id") or "")
            if not token_id or token_id in seen:
                continue
            if not reverse_live:
                break
            forward_reason = str(row.get("forward_reason") or "")
            strategy = str(cfg.get("reverse_strategy") or "").strip().lower()
            if cfg.get("reverse_leader_only"):
                strategy = "sweep_leader"
            elif not strategy:
                # Backwards compatible: without an explicit strategy the old
                # "every reverse leg" behaviour applies.
                strategy = "all"
            if strategy == "sweep_leader":
                # Only the sweep leader's No carries a positive-EV asymmetry.
                if forward_reason != "sweep_tail_winner_yes":
                    continue
            elif strategy == "diurnal_max":
                # Daily-max diurnal reversals: the only path measured with a
                # double-digit forward miss rate. Require the forward leg to be
                # genuinely buyable: its edge gate implies a reverse price of at
                # least MIN_NET_EDGE, so sub-0.0075 tickets are dust the forward
                # never buys (0 wins in 221 sampled tickets).
                if not forward_reason.startswith("diurnal_max"):
                    continue
                floor = float(cfg.get("reverse_diurnal_min_price") or 0.0075)
                cap = float(cfg.get("reverse_diurnal_max_price") or 0.20)
                exec_price = as_float(
                    (row.get("economics") or {}).get("execution_price")
                )
                if exec_price is not None and (
                    exec_price < floor - 1e-9 or exec_price > cap + 1e-9
                ):
                    continue
            elif strategy == "all":
                pass
            else:
                continue
            if cfg.get("reverse_exclude_source_final") and forward_reason.startswith(
                "source_final"
            ):
                continue
            keys = _instrument_keys(row, token_id)
            if keys & self._reverse_taken_tokens:
                continue
            allowed, blocked_reason = self._reverse_budget_available(cfg)
            if not allowed:
                break
            seen.add(token_id)
            print(
                "LIVE reverse-take {} {} {} @ {}".format(
                    row.get("event_group_id"),
                    row.get("target_outcome"),
                    row.get("trade_side"),
                    (row.get("economics") or {}).get("execution_price"),
                ),
                flush=True,
            )
            taken = self.take_opportunity(
                event_group_id=str(row.get("event_group_id") or ""),
                target_outcome=str(row.get("target_outcome") or ""),
                live=True,
                require_locked_no=False,
                token_ledger="reverse",
            )
            if taken.get("ok"):
                with self.lock:
                    self._reverse_taken_tokens.update(keys)
                self._reverse_pending.pop(token_id, None)
                self._persist_reverse_state()
            else:
                self._remember_reverse_pending(row, token_id, taken)
            takes.append(taken)
        for row in result.get("rows") or []:
            if not isinstance(row, dict) or row.get("status") != "opportunity":
                continue
            # Sell-Yes needs Yes inventory (no mint path yet). Never auto-take it.
            if str(row.get("order_side") or "BUY").upper() == "SELL":
                continue
            token_id = str(row.get("book_token_id") or row.get("winning_token_id") or "")
            if not token_id:
                continue
            reason = str(row.get("reason") or "")
            if row.get("reverse") or reason.startswith("reverse_"):
                continue
            diurnal = reason in DIURNAL_REASONS
            sweep_tail = reason in SWEEP_TAIL_REASONS
            if sweep_tail and is_regime_change_snapshot(row.get("diurnal")):
                continue
            keys = _instrument_keys(row, token_id)
            if diurnal:
                if not _diurnal_side_enabled(cfg, row):
                    continue
                if keys & self._diurnal_seen_tokens or token_id in seen:
                    continue
                self._diurnal_seen_tokens.update(keys)
                economics = row.get("economics") if isinstance(row.get("economics"), dict) else {}
                scanned_ask = as_float(economics.get("best_ask"))
                if scanned_ask is not None and _price_below(scanned_ask, cfg.get("diurnal_min_price")):
                    self._persist_diurnal_seen()
                    continue
                if keys & self._diurnal_taken_tokens:
                    self._persist_diurnal_seen()
                    continue
            elif sweep_tail:
                if not sweep_tail_live:
                    continue
                if keys & self._sweep_tail_taken_tokens or token_id in seen:
                    continue
            elif not live_orders:
                continue
            elif keys & self._taken_tokens or keys & self._limit_taken_tokens or token_id in seen:
                continue
            seen.add(token_id)
            event_id = str(row.get("event_group_id") or "")
            outcome = str(row.get("target_outcome") or "")
            print(
                "LIVE auto-take {} {} {}".format(event_id, outcome, row.get("trade_side")),
                flush=True,
            )
            taken = self.take_opportunity(
                event_group_id=event_id,
                target_outcome=outcome,
                live=True,
                require_locked_no=not (diurnal or sweep_tail),
                token_ledger=(
                    "diurnal" if diurnal else ("sweep_tail" if sweep_tail else "finality")
                ),
            )
            if sweep_tail and taken.get("ok"):
                with self.lock:
                    self._sweep_tail_taken_tokens.update(keys)
            if diurnal and not _diurnal_buy_settled(taken):
                self._forget_diurnal_book(keys)
            elif diurnal:
                self._persist_diurnal_seen()
            takes.append(taken)
        return takes

    def _reverse_mode(self) -> bool:
        from .env import trading_config

        try:
            return bool(trading_config().get("reverse_only"))
        except Exception:  # noqa: BLE001
            return False

    def _remember_reverse_pending(
        self, row: dict[str, Any], token_id: str, taken: dict[str, Any]
    ) -> None:
        """Keep an unfilled reverse ticket alive for the top-up window."""

        now = time.monotonic()
        error = str(taken.get("error") or "")
        if error in {
            "already_taken",
            "market_not_tradable",
            "invalid_market",
            "gamma_refresh_failed",
            "reverse_ask_out_of_band",
            "reverse_daily_cap",
            "reverse_weekly_cap",
        }:
            self._reverse_pending.pop(token_id, None)
            return
        info = self._reverse_pending.get(token_id)
        if info is None:
            info = {
                "first_at": now,
                "attempts": 0,
                "row": copy.deepcopy(row),
            }
            self._reverse_pending[token_id] = info
        info["last_attempt"] = now
        info["last_error"] = error
        info["attempts"] = int(info.get("attempts") or 0) + 1

    def _retry_reverse_pending(self) -> list[dict[str, Any]]:
        """Top-up window: retry an unfilled reverse ticket every N seconds."""

        from .env import trading_config

        cfg = trading_config()
        if not (cfg.get("live_orders") and cfg.get("reverse_orders")):
            return []
        if self.fixture or not self._reverse_pending:
            return []
        window = float(cfg.get("reverse_retry_window_s") or 300.0)
        interval = float(cfg.get("reverse_retry_interval_s") or 60.0)
        now = time.monotonic()
        results: list[dict[str, Any]] = []
        for token_id, info in list(self._reverse_pending.items()):
            age = now - float(info.get("first_at") or now)
            if age > window or token_id in self._reverse_taken_tokens:
                self._reverse_pending.pop(token_id, None)
                continue
            if now - float(info.get("last_attempt") or 0.0) < interval:
                continue
            allowed, blocked = self._reverse_budget_available(cfg)
            if not allowed:
                if blocked in {"reverse_daily_cap", "reverse_weekly_cap"}:
                    continue
            row = info.get("row") if isinstance(info.get("row"), dict) else {}
            event_id = str(row.get("event_group_id") or "")
            outcome = str(row.get("target_outcome") or "")
            if not event_id:
                self._reverse_pending.pop(token_id, None)
                continue
            print(
                "LIVE reverse-topup {} {} attempt={}".format(
                    event_id, outcome, int(info.get("attempts") or 0) + 1
                ),
                flush=True,
            )
            taken = self.take_opportunity(
                event_group_id=event_id,
                target_outcome=outcome,
                live=True,
                require_locked_no=False,
                token_ledger="reverse",
            )
            if taken.get("ok"):
                with self.lock:
                    self._reverse_taken_tokens.update(_instrument_keys(row, token_id))
                self._reverse_pending.pop(token_id, None)
                self._persist_reverse_state()
            else:
                info["last_attempt"] = now
                info["attempts"] = int(info.get("attempts") or 0) + 1
                info["last_error"] = str(taken.get("error") or "")
            results.append(taken)
        return results

    def _auto_place_limit_orders(self, result: dict[str, Any]) -> list[dict[str, Any]]:
        """GTC buy at the tick's limit price, sized by min(balance, LIMIT_ORDER_USDC)."""

        from .env import trading_config
        from .models import utc_now
        from .orders import (
            LiveOrderError,
            fetch_collateral_usdc,
            limit_price_for_tick,
            order_usdc_below_balance,
            quantize_limit_buy,
            submit_gtc_buy,
        )

        cfg = trading_config()
        if not cfg.get("limit_orders") or self.fixture:
            return []
        if cfg.get("reverse_only"):
            # Reverse mode is FAK-only; resting GTCs would re-open the forward book.
            return []
        base_price = float(cfg["limit_order_price"])
        price_001 = float(cfg["limit_order_price_001"])
        min_price = float(cfg["limit_order_min_price"])
        max_price = float(cfg["limit_order_max_price"])
        max_usdc = float(cfg["limit_order_usdc"])
        if base_price < min_price or base_price > max_price:
            return []
        live = bool(cfg.get("live_orders"))
        remaining_usdc: Optional[float] = None
        balance_loaded = False
        placed: list[dict[str, Any]] = []
        seen: set[str] = set()
        for row in result.get("rows") or []:
            token_id = _limit_lock_token(row)
            if not token_id:
                continue
            reason = str(row.get("match_reason") or row.get("reason") or "")
            if reason in DIURNAL_REASONS or str(row.get("reason") or "") in DIURNAL_REASONS:
                continue
            keys = _instrument_keys(row, token_id)
            if (
                keys & self._taken_tokens
                or keys & self._limit_taken_tokens
                or keys & self._limit_attempted_tokens
                or token_id in seen
            ):
                continue
            economics = row.get("economics") if isinstance(row.get("economics"), dict) else {}
            book = row.get("book") if isinstance(row.get("book"), dict) else {}
            market = row.get("market") if isinstance(row.get("market"), dict) else {}
            tick_size = (
                as_float(economics.get("tick_size"))
                or as_float(book.get("tick_size"))
                or as_float(market.get("tick_size"))
            )
            if tick_size is None or tick_size <= 0:
                placed.append(
                    {
                        "ok": False,
                        "error": "missing_tick_size",
                        "token_id": token_id,
                        "event_group_id": row.get("event_group_id"),
                        "target_outcome": row.get("target_outcome"),
                        "reason": reason,
                    }
                )
                continue
            min_order = float(
                economics.get("min_order_size")
                or book.get("min_order_size")
                or market.get("min_order_size")
                or 0.0
            )
            if min_order <= 0:
                placed.append(
                    {
                        "ok": False,
                        "error": "missing_min_order_size",
                        "token_id": token_id,
                        "event_group_id": row.get("event_group_id"),
                        "target_outcome": row.get("target_outcome"),
                        "reason": reason,
                    }
                )
                continue
            if live and not balance_loaded:
                try:
                    remaining_usdc = float(fetch_collateral_usdc(cfg))
                except LiveOrderError as exc:
                    return [
                        {
                            "ok": False,
                            "error": "balance_fetch_failed",
                            "detail": str(exc),
                        }
                    ]
                print(
                    "LIMIT balance {:.4f} USDC · cap {:.4f}".format(remaining_usdc, max_usdc),
                    flush=True,
                )
                balance_loaded = True
            budget = float(max_usdc)
            price = limit_price_for_tick(tick_size, price=base_price, price_001=price_001)
            band_max = max(max_price, price_001) if abs(float(tick_size) - 0.001) <= 1e-9 else max_price
            if price < min_price or price > band_max + 1e-12:
                placed.append(
                    {
                        "ok": False,
                        "error": "limit_price_outside_band",
                        "token_id": token_id,
                        "event_group_id": row.get("event_group_id"),
                        "target_outcome": row.get("target_outcome"),
                        "reason": reason,
                        "price": price,
                        "min_price": min_price,
                        "max_price": band_max,
                    }
                )
                continue
            try:
                px, size = quantize_limit_buy(
                    price,
                    budget,
                    tick_size=tick_size,
                    min_order=min_order,
                )
            except LiveOrderError as exc:
                error = str(exc)
                if remaining_usdc is not None and error in {
                    "limit_order_exceeds_usdc",
                    "cannot_quantize_buy_amount",
                    "invalid_max_usdc",
                }:
                    error = "insufficient_balance"
                placed.append(
                    {
                        "ok": False,
                        "error": error,
                        "token_id": token_id,
                        "event_group_id": row.get("event_group_id"),
                        "target_outcome": row.get("target_outcome"),
                        "reason": reason,
                        "price": price,
                        "max_usdc": max_usdc,
                        "budget_usdc": budget,
                        "balance_usdc": remaining_usdc,
                        "min_order_size": min_order,
                    }
                )
                if error == "insufficient_balance":
                    break
                continue
            if px < min_price or px > band_max + 1e-12:
                placed.append(
                    {
                        "ok": False,
                        "error": "limit_price_outside_band_after_tick",
                        "token_id": token_id,
                        "event_group_id": row.get("event_group_id"),
                        "target_outcome": row.get("target_outcome"),
                        "reason": reason,
                        "price": px,
                        "min_price": min_price,
                        "max_price": band_max,
                    }
                )
                continue
            if size + 1e-12 < min_order:
                placed.append(
                    {
                        "ok": False,
                        "error": "limit_size_below_min_order",
                        "token_id": token_id,
                        "event_group_id": row.get("event_group_id"),
                        "target_outcome": row.get("target_outcome"),
                        "reason": reason,
                        "price": px,
                        "size": size,
                        "min_order_size": min_order,
                    }
                )
                continue
            gate = self._check_forecast_gate(
                row, cfg, order_type="GTC", price=px, size=size
            )
            if not gate["allowed"]:
                placed.append(
                    {
                        "ok": False,
                        "error": "forecast_gate_blocked",
                        "gate_reason": gate["reason"],
                        "token_id": token_id,
                        "event_group_id": row.get("event_group_id"),
                        "target_outcome": row.get("target_outcome"),
                    }
                )
                continue
            notional = round(px * size, 6)
            seen.add(token_id)
            stamp = utc_now().isoformat()
            record: dict[str, Any] = {
                "ok": True,
                "dry_run": not live,
                "status": "simulated_gtc" if not live else "submitted",
                "order_type": "GTC",
                "limit_orders": True,
                "token_id": token_id,
                "price": px,
                "size": size,
                "usdc": round(notional, 4),
                "budget_usdc": round(budget, 4),
                "balance_usdc": None if remaining_usdc is None else round(float(remaining_usdc), 4),
                "trade_side": row.get("trade_side"),
                "order_side": "BUY",
                "reason": reason,
                "event_group_id": row.get("event_group_id"),
                "target_outcome": row.get("target_outcome"),
                "market_id": row.get("market_id"),
                "created_at": stamp,
            }
            if live:
                self._limit_attempted_tokens.update(keys)
                try:
                    try:
                        exchange = submit_gtc_buy(token_id=token_id, price=px, size=size, config=cfg)
                    except LiveOrderError as exc:
                        # The exchange can change a token's tick after the book
                        # snapshot was fetched. Its signing check refreshes the
                        # tick and reports the authoritative value.
                        if (
                            abs(float(tick_size) - 0.001) > 1e-9
                            or "breaks minimum tick size rule 0.01" not in str(exc)
                        ):
                            raise
                        retry_px, retry_size = quantize_limit_buy(
                            limit_price_for_tick(
                                0.01, price=base_price, price_001=price_001
                            ),
                            budget,
                            tick_size=0.01,
                            min_order=min_order,
                        )
                        if (
                            retry_px < min_price
                            or retry_px > max_price + 1e-12
                            or retry_px > px + 1e-12
                            or retry_size + 1e-12 < min_order
                        ):
                            raise LiveOrderError("limit_tick_retry_outside_bounds") from exc
                        retry_gate = self._check_forecast_gate(
                            row, cfg, order_type="GTC", price=retry_px, size=retry_size
                        )
                        if not retry_gate["allowed"]:
                            record["gate_reason"] = retry_gate["reason"]
                            raise LiveOrderError("forecast_gate_blocked") from exc
                        record["retry_from_price"] = px
                        record["retry_tick_size"] = 0.01
                        px, size = retry_px, retry_size
                        notional = round(px * size, 6)
                        record.update({
                            "price": px,
                            "size": size,
                            "usdc": round(notional, 4),
                        })
                        exchange = submit_gtc_buy(token_id=token_id, price=px, size=size, config=cfg)
                    record["exchange"] = exchange
                    record["status"] = "submitted"
                    order_id = _exchange_order_id(exchange)
                    if order_id:
                        record["order_id"] = order_id
                    self._limit_taken_tokens.update(keys)
                    self._open_limit_orders[token_id] = {
                        "order_id": order_id,
                        "keys": keys,
                        "event_group_id": row.get("event_group_id"),
                        "target_outcome": row.get("target_outcome"),
                    }
                except LiveOrderError as exc:
                    record.update({"ok": False, "status": "error", "error": str(exc)})
            else:
                # Session dedupe even in dry-run so we do not spam simulations each tick.
                self._limit_taken_tokens.update(keys)
                self._open_limit_orders[token_id] = {
                    "order_id": "",
                    "keys": keys,
                    "event_group_id": row.get("event_group_id"),
                    "target_outcome": row.get("target_outcome"),
                }
            append_jsonl(self.data_dir / "orders.jsonl", [record])
            if record.get("ok"):
                print(
                    "LIMIT {} {} {} {} @ {} x {} ({:.4f} USDC)".format(
                        "LIVE" if live else "DRY",
                        row.get("event_group_id"),
                        row.get("target_outcome"),
                        row.get("trade_side"),
                        px,
                        size,
                        notional,
                    ),
                    flush=True,
                )
            placed.append(record)
        return placed

    def _locked_limit_tokens(self, result: dict[str, Any], cfg: dict[str, Any]) -> set[str]:
        tokens: set[str] = set()
        for row in result.get("rows") or []:
            token_id = _limit_lock_token(row)
            if token_id and token_id in self._open_limit_orders:
                gate = self._check_forecast_gate(row, cfg, order_type="GTC_RECHECK")
                if not gate["allowed"]:
                    continue
            if token_id:
                tokens.add(token_id)
        return tokens

    def _auto_cancel_stale_limit_orders(self, result: dict[str, Any]) -> list[dict[str, Any]]:
        """Cancel resting GTCs whose lock is no longer present."""

        from .env import trading_config
        from .models import utc_now
        from .orders import LiveOrderError, cancel_order

        if self.fixture or not self._open_limit_orders:
            return []
        cfg = trading_config()
        live = bool(cfg.get("live_orders"))
        locked = self._locked_limit_tokens(result, cfg)
        cancelled: list[dict[str, Any]] = []
        for token_id, info in list(self._open_limit_orders.items()):
            if token_id in locked:
                continue
            keys = set(info.get("keys") or [])
            keys.add(token_id)
            stamp = utc_now().isoformat()
            record: dict[str, Any] = {
                "ok": True,
                "dry_run": not live,
                "status": "cancelled" if live else "simulated_cancel",
                "order_type": "CANCEL",
                "token_id": token_id,
                "order_id": str(info.get("order_id") or ""),
                "event_group_id": info.get("event_group_id"),
                "target_outcome": info.get("target_outcome"),
                "created_at": stamp,
            }
            if live:
                order_id = str(info.get("order_id") or "")
                if not order_id:
                    record.update({"ok": False, "status": "error", "error": "missing_order_id"})
                    append_jsonl(self.data_dir / "orders.jsonl", [record])
                    cancelled.append(record)
                    continue
                try:
                    exchange = cancel_order(order_id=order_id, config=cfg)
                    record["exchange"] = exchange
                except LiveOrderError as exc:
                    record.update({"ok": False, "status": "error", "error": str(exc)})
                    append_jsonl(self.data_dir / "orders.jsonl", [record])
                    cancelled.append(record)
                    continue
            self._open_limit_orders.pop(token_id, None)
            self._limit_taken_tokens.difference_update(keys)
            append_jsonl(self.data_dir / "orders.jsonl", [record])
            print(
                "LIMIT CANCEL {} {} {}".format(
                    "LIVE" if live else "DRY",
                    info.get("event_group_id"),
                    token_id,
                ),
                flush=True,
            )
            cancelled.append(record)
        return cancelled

    def take_opportunity(
        self,
        *,
        event_group_id: str,
        target_outcome: str = "",
        live: bool = False,
        require_locked_no: bool = True,
        token_ledger: str = "finality",
    ) -> dict[str, Any]:
        from .env import trading_config
        from .models import utc_now
        from .orders import (
            LiveOrderError,
            fetch_collateral_usdc,
            order_usdc_below_balance,
            quantize_buy,
            quantize_sell,
            submit_fak_buy,
            submit_fak_sell,
        )

        cfg = trading_config()
        wanted_event = str(event_group_id or "").strip()
        wanted_outcome = str(target_outcome or "").strip()
        if not wanted_event:
            return {"ok": False, "error": "event_required"}
        with self.lock:
            rows = [row for row in self.last_result.get("rows") or [] if isinstance(row, dict)]
        matches = _take_matches(rows, wanted_event, wanted_outcome)
        if not matches:
            return {
                "ok": False,
                "error": "row_not_found",
                "event_group_id": wanted_event,
                "target_outcome": wanted_outcome,
            }
        if len(matches) > 1:
            return {
                "ok": False,
                "error": "ambiguous_outcome",
                "matches": [
                    {
                        "event_group_id": row.get("event_group_id"),
                        "target_outcome": row.get("target_outcome"),
                        "status": row.get("status"),
                        "order_side": row.get("order_side"),
                    }
                    for row in matches[:20]
                ],
            }
        row = copy.deepcopy(matches[0])
        order_side_hint = str(row.get("order_side") or "BUY").upper()
        if live and order_side_hint == "SELL":
            return {
                "ok": False,
                "error": "sell_yes_requires_inventory",
                "hint": (
                    "Dead-bucket sell Yes is dry-run only until inventory/mint is wired. "
                    "Live FAK sells need Yes shares in the wallet; auto-take never submits them."
                ),
                "row": _slim_row(row),
            }
        token_id = str(row.get("book_token_id") or row.get("winning_token_id") or "")
        if not token_id:
            return {"ok": False, "error": "missing_token", "row": _slim_row(row)}
        row_reason = str(row.get("reason") or "")
        reverse_ledger = token_ledger == "reverse" or bool(row.get("reverse"))
        sweep_tail_row = (
            not reverse_ledger
            and (
                row_reason in SWEEP_TAIL_REASONS
                or str(row.get("match_reason") or "") in SWEEP_TAIL_REASONS
                or isinstance(row.get("sweep_tail"), dict)
                or token_ledger == "sweep_tail"
            )
        )
        if sweep_tail_row and is_regime_change_snapshot(row.get("diurnal")):
            return {
                "ok": False,
                "error": "sweep_tail_regime_change",
                "row": _slim_row(row),
            }
        diurnal_ledger = (not reverse_ledger) and (
            token_ledger == "diurnal"
            or (token_ledger == "finality" and row_reason in DIURNAL_REASONS)
        )
        sweep_tail_ledger = (not reverse_ledger) and (
            token_ledger == "sweep_tail"
            or (token_ledger == "finality" and row_reason in SWEEP_TAIL_REASONS)
        )
        if sweep_tail_ledger or reverse_ledger:
            require_locked_no = False
        if reverse_ledger:
            own_tokens = self._reverse_taken_tokens
        elif diurnal_ledger:
            own_tokens = self._diurnal_taken_tokens
        elif sweep_tail_ledger:
            own_tokens = self._sweep_tail_taken_tokens
        else:
            own_tokens = self._taken_tokens
        if diurnal_ledger or sweep_tail_ledger or reverse_ledger:
            blocked_tokens = own_tokens
        else:
            blocked_tokens = self._taken_tokens | self._limit_taken_tokens
        if live and (_instrument_keys(row, token_id) & blocked_tokens):
            return {
                "ok": False,
                "error": "already_taken",
                "token_id": token_id,
                "event_group_id": row.get("event_group_id"),
                "target_outcome": row.get("target_outcome"),
            }
        market_payload = row.get("market") if isinstance(row.get("market"), dict) else {}
        try:
            market = normalize_market(market_payload)
        except Exception as exc:  # noqa: BLE001
            return {"ok": False, "error": "invalid_market", "detail": str(exc)}
        if live and not self.fixture:
            if not market.market_id:
                return {"ok": False, "error": "invalid_market", "detail": "missing_market_id"}
            try:
                market = normalize_market(
                    GammaClient(http=self.http).get_market(market.market_id)
                )
                row["market"] = market.to_dict()
            except Exception as exc:  # noqa: BLE001
                return {
                    "ok": False,
                    "error": "gamma_refresh_failed",
                    "detail": str(exc),
                }
            if not market.tradable:
                return {
                    "ok": False,
                    "error": "market_not_tradable",
                    "market_id": market.market_id,
                }
        if reverse_ledger:
            order_budget = float(cfg["reverse_order_usdc"])
        elif diurnal_ledger:
            order_budget = float(cfg["diurnal_order_usdc"])
        elif sweep_tail_ledger:
            order_budget = float(cfg["sweep_tail_order_usdc"])
        else:
            order_budget = float(cfg["max_order_usdc"])
        if live:
            try:
                balance_usdc = float(fetch_collateral_usdc(cfg))
            except LiveOrderError as exc:
                return {"ok": False, "error": "balance_fetch_failed", "detail": str(exc)}
        books = self.scanner.clob_client.fetch_books([token_id])
        row["status"] = "rule_matched"
        original_max_usdc = float(self.scanner.config.max_usdc)
        original_diurnal_usdc = float(self.scanner.config.diurnal_order_usdc)
        original_sweep_tail_usdc = float(self.scanner.config.sweep_tail_order_usdc)
        original_target = float(self.scanner.config.target_shares)
        self.scanner.config.max_usdc = order_budget
        if diurnal_ledger:
            self.scanner.config.diurnal_order_usdc = order_budget
        if sweep_tail_ledger:
            self.scanner.config.sweep_tail_order_usdc = order_budget
        self.scanner.config.target_shares = max(original_target, order_budget * 1000.0)
        try:
            self.scanner._evaluate_matched_row(row, books, {market.market_id: market}, utc_now())
        finally:
            self.scanner.config.max_usdc = original_max_usdc
            self.scanner.config.diurnal_order_usdc = original_diurnal_usdc
            self.scanner.config.sweep_tail_order_usdc = original_sweep_tail_usdc
            self.scanner.config.target_shares = original_target
        if row.get("status") != "opportunity":
            return {
                "ok": False,
                "error": str(row.get("reason") or "not_opportunity"),
                "row": _slim_row(row),
            }
        lock = _lock_snapshot(row)
        if require_locked_no and not lock.get("locked"):
            return {
                "ok": False,
                "error": "not_locked_no",
                "lock": lock,
                "row": _slim_row(row),
            }
        economics = row.get("economics") if isinstance(row.get("economics"), dict) else {}
        book = row.get("book") if isinstance(row.get("book"), dict) else {}
        tick_size = (
            as_float(economics.get("tick_size"))
            or as_float(book.get("tick_size"))
            or as_float(market.tick_size)
        )
        if tick_size is None or tick_size <= 0:
            return {"ok": False, "error": "missing_tick_size", "row": _slim_row(row)}
        order_side = str(row.get("order_side") or economics.get("order_side") or "BUY").upper()
        price = float(economics.get("worst_price") or economics.get("execution_price") or 0.0)
        size = float(economics.get("execution_shares") or 0.0)
        min_order = float(economics.get("min_order_size") or 0.0)
        if price <= 0.0 or size <= 0.0:
            return {"ok": False, "error": "invalid_size_or_price", "row": _slim_row(row)}
        if diurnal_ledger:
            unit_price = as_float(economics.get("best_ask"))
            if unit_price is None:
                unit_price = price
            min_price = float(cfg.get("diurnal_min_price") or 0.90)
            if _price_below(unit_price, min_price):
                return {
                    "ok": False,
                    "error": "diurnal_price_below_min",
                    "price": unit_price,
                    "min_price": min_price,
                    "row": _slim_row(row),
                }
        max_shares = order_budget / price
        size = min(size, max_shares)
        try:
            if order_side == "SELL":
                price, size = quantize_sell(
                    price,
                    size,
                    order_budget,
                    tick_size=tick_size,
                )
            else:
                price, size = quantize_buy(
                    price,
                    size,
                    order_budget,
                    tick_size=tick_size,
                )
        except LiveOrderError as exc:
            error = str(exc)
            if live and error in {"cannot_quantize_buy_amount", "invalid_max_usdc"}:
                error = "insufficient_balance"
            return {"ok": False, "error": error, "price": price, "size": size, "budget_usdc": order_budget}
        if min_order > 0 and size + 1e-12 < min_order:
            if reverse_ledger:
                cap = float(cfg["reverse_order_usdc"])
            elif diurnal_ledger:
                cap = float(cfg["diurnal_order_usdc"])
            elif sweep_tail_ledger:
                cap = float(cfg["sweep_tail_order_usdc"])
            else:
                cap = float(cfg["max_order_usdc"])
            below_balance = live and order_budget + 1e-9 < cap
            return {
                "ok": False,
                "error": "insufficient_balance" if below_balance else "max_usdc_below_min_order",
                "max_order_usdc": cap,
                "budget_usdc": order_budget,
                "min_order_size": min_order,
                "price": price,
            }
        if order_side == "BUY" and not reverse_ledger:
            # The forecast gate proves the observation already decides the
            # outcome. Reverse mode deliberately bets on that being wrong, so
            # applying the forward gate here would block every ticket.
            gate = self._check_forecast_gate(
                row, cfg, order_type="FAK", price=price, size=size
            )
            if not gate["allowed"]:
                return {
                    "ok": False,
                    "error": "forecast_gate_blocked",
                    "gate_reason": gate["reason"],
                    "gate": gate,
                    "event_group_id": row.get("event_group_id"),
                    "target_outcome": row.get("target_outcome"),
                }
        record = {
            "client_order_id": str(uuid.uuid4()),
            "created_at": utc_now().isoformat(),
            "event_group_id": row.get("event_group_id"),
            "market_id": row.get("market_id"),
            "target_outcome": row.get("target_outcome"),
            "trade_side": row.get("trade_side"),
            "order_side": order_side,
            "token_id": token_id,
            "side": order_side,
            "order_type": "FAK",
            "price": price,
            "size": size,
            "notional_usdc": round(price * size, 6),
            "economics": economics,
            "reason": row.get("reason"),
            "lock": lock,
            "dry_run": not bool(live),
            "live_requested": bool(live),
        }
        if live:
            side = str(row.get("trade_side") or "").upper()
            if reverse_ledger:
                live_allowed = bool(cfg.get("reverse_orders"))
                disabled = "reverse_orders_disabled"
                hint = "Set REVERSE_ORDERS=true in .env, then pass --live"
            elif diurnal_ledger:
                live_allowed = _diurnal_side_enabled(cfg, row)
                if side == "NO":
                    disabled = "diurnal_no_orders_disabled"
                    hint = "Set DIURNAL_NO_ORDERS=true in .env to buy diurnal No"
                else:
                    disabled = "diurnal_yes_orders_disabled"
                    hint = "Set DIURNAL_YES_ORDERS=true in .env to buy diurnal Yes"
            elif sweep_tail_ledger:
                live_allowed = bool(cfg.get("sweep_tail_orders"))
                disabled = "sweep_tail_orders_disabled"
                hint = "Set SWEEP_TAIL_ORDERS=true in .env, then pass --live"
            else:
                live_allowed = bool(cfg.get("live_orders"))
                disabled = "live_orders_disabled"
                hint = "Set LIVE_ORDERS=true in .env, then pass --live"
            if not live_allowed:
                record["status"] = "blocked"
                record["error"] = disabled
                append_jsonl(self.data_dir / "orders.jsonl", [record])
                return {
                    "ok": False,
                    "error": record["error"],
                    "hint": hint,
                    "order": record,
                    "trading": self.trading_status(),
                }
            submit_cfg = dict(cfg)
            if diurnal_ledger:
                submit_cfg["diurnal_live_submit"] = True
            with self.lock:
                fill_keys = _instrument_keys(row, token_id)
                if fill_keys & own_tokens or (
                    not (diurnal_ledger or sweep_tail_ledger or reverse_ledger)
                    and fill_keys & self._limit_taken_tokens
                ):
                    return {
                        "ok": False,
                        "error": "already_taken",
                        "token_id": token_id,
                        "event_group_id": row.get("event_group_id"),
                        "target_outcome": row.get("target_outcome"),
                    }
                own_tokens.update(fill_keys)
            try:
                submit = submit_fak_sell if order_side == "SELL" else submit_fak_buy
                exchange = submit(
                    token_id=token_id,
                    price=price,
                    size=size,
                    config=submit_cfg,
                )
                record["exchange"] = exchange
                if isinstance(exchange, dict):
                    record["status"] = str(exchange.get("status") or "submitted")
                    if exchange.get("order_id"):
                        record["client_order_id"] = str(exchange.get("order_id"))
                else:
                    record["status"] = "submitted"
            except LiveOrderError as exc:
                with self.lock:
                    own_tokens.difference_update(fill_keys)
                record["status"] = "error"
                record["error"] = str(exc)
                append_jsonl(self.data_dir / "orders.jsonl", [record])
                return {"ok": False, "error": str(exc), "order": record}
            except Exception as exc:  # noqa: BLE001
                with self.lock:
                    own_tokens.difference_update(fill_keys)
                record["status"] = "error"
                record["error"] = str(exc)
                append_jsonl(self.data_dir / "orders.jsonl", [record])
                return {"ok": False, "error": str(exc), "order": record}
            if reverse_ledger and not _fak_filled(record):
                # FAK came back empty: release the token so the 1-5 minute
                # top-up window can retry, and do not count it against the caps.
                with self.lock:
                    own_tokens.difference_update(fill_keys)
                record["status"] = "unfilled"
                append_jsonl(self.data_dir / "orders.jsonl", [record])
                return {
                    "ok": False,
                    "error": "reverse_no_fill",
                    "order": record,
                    "trading": self.trading_status(),
                }
            if reverse_ledger:
                self._roll_reverse_counters()
                self._reverse_state["day_orders"] = int(
                    self._reverse_state.get("day_orders") or 0
                ) + 1
                self._reverse_state["week_orders"] = int(
                    self._reverse_state.get("week_orders") or 0
                ) + 1
                self._reverse_state["week_spend"] = round(
                    float(self._reverse_state.get("week_spend") or 0.0)
                    + float(record.get("notional_usdc") or order_budget),
                    6,
                )
                self._persist_reverse_state()
            with self.lock:
                summary = self.last_result.setdefault("summary", {})
                summary["live_orders_submitted"] = int(summary.get("live_orders_submitted") or 0) + 1
        else:
            record["status"] = "simulated_fak"
        append_jsonl(self.data_dir / "orders.jsonl", [record])
        return {"ok": True, "order": record, "trading": self.trading_status()}

    def _publish(self, event_type: str, data: Any) -> None:
        with self.lock:
            self._next_event_id += 1
            event = {
                "id": str(self._next_event_id),
                "type": event_type,
                "data": data,
                "created_at": datetime.now(timezone.utc).isoformat(),
            }
            self._history.append(event)
            subscribers = list(self._subscribers.values())
        for channel in subscribers:
            try:
                channel.put_nowait(event)
            except queue.Full:
                try:
                    channel.get_nowait()
                    channel.put_nowait(event)
                except (queue.Empty, queue.Full):
                    pass

    def subscribe(self, last_event_id: int = 0) -> tuple[int, queue.Queue[dict[str, Any]]]:
        channel: queue.Queue[dict[str, Any]] = queue.Queue(maxsize=32)
        with self.lock:
            self._subscriber_id += 1
            ident = self._subscriber_id
            self._subscribers[ident] = channel
            pending = [event for event in self._history if int(event.get("id") or 0) > int(last_event_id or 0)]
        if last_event_id and pending:
            for event in pending[-31:]:
                channel.put(event)
        else:
            channel.put(
                {
                    "id": str(self._next_event_id),
                    "type": "snapshot",
                    "data": self.board_snapshot(),
                    "created_at": datetime.now(timezone.utc).isoformat(),
                }
            )
        return ident, channel

    def unsubscribe(self, ident: int) -> None:
        with self.lock:
            self._subscribers.pop(ident, None)
