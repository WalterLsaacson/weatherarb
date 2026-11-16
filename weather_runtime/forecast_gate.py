"""Forecast cross-check shared by every strategy that opens a weather position."""

from __future__ import annotations

import math
from typing import Any

from .models import as_float
from .rules import (
    bucket_for_outcome,
    bucket_for_value,
    bucket_impossible_while_open,
    norm_outcome,
    parse_bucket,
)


def _strong_evidence_override(
    row: dict[str, Any], rule: dict[str, Any], observation: dict[str, Any],
    metric: str, observed: float | None,
) -> str:
    """Let a confirmed outcome, irreversible NO, or 99/1 consensus outrank a forecast."""

    if observed is None or metric not in {"daily_min", "daily_max"}:
        return ""
    try:
        buckets = [parse_bucket(item) for item in rule.get("buckets") or []]
        rounding = str(rule.get("rounding") or "whole_degree_half_toward_positive")
        current = bucket_for_value(observed, buckets, rounding=rounding)
        target = bucket_for_outcome(row.get("target_outcome"), buckets)
    except Exception:  # noqa: BLE001 - malformed rules must not bypass the gate
        return ""
    if current is None or target is None:
        return ""
    side = str(row.get("trade_side") or "").upper()
    status = str(observation.get("status") or "")
    matches_current = norm_outcome(target.outcome) == norm_outcome(current.outcome)
    if status == "final" and (
        (side == "YES" and matches_current) or (side == "NO" and not matches_current)
    ):
        return "forecast_override_source_final"
    if (
        side == "NO"
        and status in {"intraday", "provisional"}
        and bucket_impossible_while_open(metric, observed, target, rounding=rounding)
    ):
        return "forecast_override_monotonic_no"

    sweep = row.get("sweep_tail") if isinstance(row.get("sweep_tail"), dict) else {}
    leader = str(sweep.get("leader_outcome") or "")
    leader_price = as_float(sweep.get("leader_yes_probability"))
    loser_price = as_float(sweep.get("loser_max_yes_probability"))
    consensus_side = (
        (side == "YES" and norm_outcome(target.outcome) == norm_outcome(leader))
        or (side == "NO" and norm_outcome(target.outcome) != norm_outcome(leader))
    )
    if (
        str(row.get("reason") or "") in {"sweep_tail_winner_yes", "sweep_tail_loser_no"}
        and status in {"intraday", "provisional"}
        and leader
        and norm_outcome(current.outcome) == norm_outcome(leader)
        and consensus_side
        and leader_price is not None and leader_price >= 0.99
        and loser_price is not None and loser_price <= 0.01
    ):
        return "forecast_override_market_consensus"
    return ""


def assess_forecast_gate(row: dict[str, Any], forecast: dict[str, Any]) -> dict[str, Any]:
    """Apply the existing diurnal weather and extremum checks to any buy signal.

    Open-Meteo temperatures are Celsius; observations use the event rule's unit.
    A missing forecast or observation fails closed so a live order cannot bypass
    the gate during a provider outage.
    """

    rule = row.get("rule") if isinstance(row.get("rule"), dict) else {}
    observation = row.get("observation") if isinstance(row.get("observation"), dict) else {}
    metric = str(rule.get("metric") or observation.get("aggregation") or "")
    unit = str(rule.get("unit") or observation.get("unit") or "C").upper().replace("°", "")
    observed = as_float(observation.get("value"))
    field = "temperature_min" if metric == "daily_min" else "temperature_max"
    day = forecast.get("second_day") if isinstance(forecast.get("second_day"), dict) else {}
    predicted_c = as_float(day.get(field))
    if predicted_c is None:
        predicted_c = as_float(forecast.get("forecast_" + field))
    if predicted_c is not None and not math.isfinite(predicted_c):
        predicted_c = None
    predicted = (
        predicted_c * 9.0 / 5.0 + 32.0
        if predicted_c is not None and unit.startswith("F")
        else predicted_c
    )
    rounded = (
        math.floor(predicted) if metric == "daily_min" else math.ceil(predicted)
    ) if predicted is not None and metric in {"daily_min", "daily_max"} else None
    first_class = str(forecast.get("forecast_weather_class_first_day") or "unknown")
    second_class = str(forecast.get("forecast_weather_class_second_day") or "unknown")
    status = str(forecast.get("status") or "unknown")

    if metric not in {"daily_min", "daily_max"}:
        reason = "forecast_metric_unsupported"
    elif observed is None:
        reason = "forecast_observation_unknown"
    elif status != "ok" or first_class == "unknown" or second_class == "unknown":
        reason = "forecast_weather_unknown"
    elif first_class != second_class:
        reason = "forecast_weather_mismatch"
    elif rounded is None:
        reason = "forecast_temperature_unknown"
    elif metric == "daily_min" and rounded < observed:
        reason = "forecast_min_not_reached"
    elif metric == "daily_max" and rounded > observed:
        reason = "forecast_max_not_reached"
    else:
        reason = "forecast_passed"

    if reason != "forecast_passed":
        reason = _strong_evidence_override(row, rule, observation, metric, observed) or reason

    return {
        "allowed": reason == "forecast_passed" or reason.startswith("forecast_override_"),
        "reason": reason,
        "metric": metric,
        "unit": unit,
        "observed": observed,
        "predicted": predicted,
        "predicted_rounded": rounded,
        "forecast_status": status,
        "forecast_error": str(forecast.get("error") or ""),
        "forecast_fetched_at": forecast.get("fetched_at"),
        "forecast_weather_class_first_day": first_class,
        "forecast_weather_class_second_day": second_class,
        "forecast_first_day": forecast.get("first_day"),
        "forecast_second_day": forecast.get("second_day"),
    }
