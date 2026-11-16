"""Optional live FAK and GTC buys. Dry-run never imports the signer."""

from __future__ import annotations

import math
from contextlib import contextmanager
from dataclasses import replace
from decimal import Decimal, ROUND_DOWN
from typing import Any, Iterator, Optional


class LiveOrderError(RuntimeError):
    """Raised when live credentials or the CLOB client cannot submit."""


def jsonable(value: Any) -> Any:
    if value is None or isinstance(value, (str, int, float, bool)):
        return value
    if isinstance(value, Decimal):
        return str(value)
    if hasattr(value, "model_dump"):
        return jsonable(value.model_dump())
    if isinstance(value, dict):
        return {str(key): jsonable(item) for key, item in value.items()}
    if isinstance(value, (list, tuple)):
        return [jsonable(item) for item in value]
    return str(value)


def _tick_quantum(tick_size: Optional[float]) -> Decimal:
    tick = Decimal(str(tick_size if tick_size is not None else 0.01))
    if tick <= 0:
        raise LiveOrderError("invalid_tick_size")
    return tick


def quantize_buy(
    price: float,
    size: float,
    max_usdc: float,
    *,
    tick_size: Optional[float] = None,
) -> tuple[float, float]:
    """FAK buys: snap price to the tick and keep the USDC notional in cents.

    Market buys reject a maker amount finer than 2 decimals and a share
    size finer than 2 decimals. 0.99 * 5.05 is 4.9995, so the size steps
    down to the largest 0.01 lot whose product is an exact cent.
    """

    cent = Decimal("0.01")
    share_q = Decimal("0.01")
    tick = _tick_quantum(tick_size)
    px = Decimal(str(price)).quantize(tick, rounding=ROUND_DOWN)
    if px <= 0:
        raise LiveOrderError("invalid_price")
    budget = Decimal(str(max_usdc)).quantize(cent, rounding=ROUND_DOWN)
    shares = Decimal(str(size)).quantize(share_q, rounding=ROUND_DOWN)
    if shares <= 0:
        raise LiveOrderError("invalid_size")
    if px * shares > budget:
        shares = (budget / px).quantize(share_q, rounding=ROUND_DOWN)
    if shares <= 0:
        raise LiveOrderError("cannot_quantize_buy_amount")
    scale = max(0, -px.as_tuple().exponent)
    p_int = int((px * (Decimal(10) ** scale)).to_integral_value())
    if p_int <= 0:
        raise LiveOrderError("invalid_price")
    step = (10**scale) // math.gcd(p_int, 10**scale)
    lots = int((shares / share_q).to_integral_value(rounding=ROUND_DOWN))
    lots -= lots % step
    if lots <= 0:
        raise LiveOrderError("cannot_quantize_buy_amount")
    shares = share_q * lots
    maker = px * shares
    if maker <= 0 or maker > budget or maker != maker.quantize(cent):
        raise LiveOrderError("cannot_quantize_buy_amount")
    return float(px), float(shares)


def quantize_sell(
    price: float,
    size: float,
    max_usdc: float,
    *,
    tick_size: Optional[float] = None,
) -> tuple[float, float]:
    """FAK sells: snap price to market tick and cap proceeds by max_usdc."""

    return quantize_buy(price, size, max_usdc, tick_size=tick_size)


def fetch_collateral_usdc(config: Optional[dict[str, Any]] = None) -> float:
    """Return available CLOB collateral balance in USDC (6-decimal base units)."""

    from .env import trading_config

    cfg = dict(config or trading_config())
    client = _secure_client(cfg)
    try:
        payload = client.get_balance_allowance(asset_type="COLLATERAL")
    except Exception as exc:  # noqa: BLE001
        raise LiveOrderError(str(exc)) from exc
    finally:
        client.close()
    raw = payload
    if hasattr(payload, "model_dump"):
        raw = payload.model_dump()
    if isinstance(raw, dict):
        balance = raw.get("balance")
    else:
        balance = getattr(payload, "balance", None)
    try:
        units = int(balance)
    except (TypeError, ValueError) as exc:
        raise LiveOrderError("invalid_collateral_balance") from exc
    if units < 0:
        raise LiveOrderError("invalid_collateral_balance")
    return float(units) / 1_000_000.0


def order_usdc_below_balance(amount: float) -> float:
    """Floor a balance-sized budget to whole USDC, then subtract 2 for fee headroom."""

    whole = Decimal(str(amount)).to_integral_value(rounding=ROUND_DOWN)
    budget = whole - Decimal(2)
    if budget <= 0:
        raise LiveOrderError("invalid_max_usdc")
    return float(budget)


def limit_price_for_tick(
    tick_size: Optional[float],
    *,
    price: float,
    price_001: float,
) -> float:
    """0.001-tick books use LIMIT_ORDER_PRICE_001; other ticks use LIMIT_ORDER_PRICE."""

    if tick_size is not None and abs(float(tick_size) - 0.001) <= 1e-9:
        return float(price_001)
    return float(price)


def quantize_limit_buy(
    price: float,
    max_usdc: float,
    *,
    tick_size: Optional[float] = None,
    min_order: Optional[float] = None,
) -> tuple[float, float]:
    """GTC buys: size shares from LIMIT_ORDER_USDC / price; refuse below exchange min."""

    cent = Decimal("0.01")
    tick = _tick_quantum(tick_size)
    px = Decimal(str(price)).quantize(tick, rounding=ROUND_DOWN)
    if px <= 0:
        raise LiveOrderError("invalid_price")
    budget = Decimal(str(max_usdc))
    if budget <= 0:
        raise LiveOrderError("invalid_max_usdc")
    shares = (budget / px).quantize(cent, rounding=ROUND_DOWN)
    if shares <= 0:
        raise LiveOrderError("cannot_quantize_buy_amount")
    if min_order is not None:
        min_shares = Decimal(str(min_order))
        if min_shares <= 0:
            raise LiveOrderError("invalid_min_order_size")
        if shares < min_shares:
            # Budget rounded below the exchange minimum; bump to min when affordable.
            if px * min_shares > budget:
                raise LiveOrderError("limit_order_exceeds_usdc")
            shares = min_shares
    return float(px), float(shares)


def submit_fak_buy(
    *,
    token_id: str,
    price: float,
    size: float,
    config: Optional[dict[str, Any]] = None,
) -> Any:
    return _submit_order(
        token_id=token_id,
        price=price,
        size=size,
        side="BUY",
        order_type="FAK",
        config=config,
    )


def submit_fak_sell(
    *,
    token_id: str,
    price: float,
    size: float,
    config: Optional[dict[str, Any]] = None,
) -> Any:
    return _submit_order(
        token_id=token_id,
        price=price,
        size=size,
        side="SELL",
        order_type="FAK",
        config=config,
    )


def submit_gtc_buy(
    *,
    token_id: str,
    price: float,
    size: float,
    config: Optional[dict[str, Any]] = None,
) -> Any:
    return _submit_order(
        token_id=token_id,
        price=price,
        size=size,
        side="BUY",
        order_type="GTC",
        config=config,
    )


def submit_gtc_sell(
    *,
    token_id: str,
    price: float,
    size: float,
    config: Optional[dict[str, Any]] = None,
    client: Optional[Any] = None,
) -> Any:
    return _submit_order(
        token_id=token_id,
        price=price,
        size=size,
        side="SELL",
        order_type="GTC",
        config=config,
        client=client,
    )


def fetch_positions(
    *,
    status: str = "OPEN",
    config: Optional[dict[str, Any]] = None,
    client: Optional[Any] = None,
) -> list[dict[str, Any]]:
    """Return simplified open positions from the account."""

    from .env import trading_config

    cfg = dict(config or trading_config())
    owned = client is None
    if owned:
        client = _secure_client(cfg)
    try:
        paginator = client.list_positions(status=str(status or "OPEN"), page_size=100)
        return [jsonable(position) for position in paginator.iter_items()]
    except Exception as exc:
        raise LiveOrderError(str(exc)) from exc
    finally:
        if owned:
            client.close()


def fetch_open_orders(config: Optional[dict[str, Any]] = None, *, client: Optional[Any] = None) -> list[dict[str, Any]]:
    """Return simplified open CLOB orders from the account."""

    from .env import trading_config

    cfg = dict(config or trading_config())
    owned = client is None
    if owned:
        client = _secure_client(cfg)
    try:
        return [jsonable(order) for order in client.list_open_orders().iter_items()]
    except Exception as exc:
        raise LiveOrderError(str(exc)) from exc
    finally:
        if owned:
            client.close()


def fetch_order(
    *,
    order_id: str,
    config: Optional[dict[str, Any]] = None,
) -> dict[str, Any]:
    """Return one CLOB order, including matched/cancelled orders when available."""

    from .env import trading_config

    cfg = dict(config or trading_config())
    client = _secure_client(cfg)
    try:
        return jsonable(client.get_order(order_id=str(order_id)))
    except Exception as exc:
        raise LiveOrderError(str(exc)) from exc
    finally:
        client.close()


def fetch_account_trades(
    *,
    token_id: Optional[str] = None,
    config: Optional[dict[str, Any]] = None,
    client: Optional[Any] = None,
) -> list[dict[str, Any]]:
    """Return simplified account trades, optionally filtered by CLOB token."""

    from .env import trading_config

    cfg = dict(config or trading_config())
    owned = client is None
    if owned:
        client = _secure_client(cfg)
    try:
        paginator = client.list_account_trades(
            token_id=str(token_id) if token_id else None,
        )
        return [jsonable(trade) for trade in paginator.iter_items()]
    except Exception as exc:
        raise LiveOrderError(str(exc)) from exc
    finally:
        if owned:
            client.close()


def fetch_order_book(
    *,
    token_id: str,
    config: Optional[dict[str, Any]] = None,
    client: Optional[Any] = None,
) -> dict[str, Any]:
    """Return one simplified CLOB order book."""

    from .env import trading_config

    cfg = dict(config or trading_config())
    owned = client is None
    if owned:
        client = _secure_client(cfg)
    try:
        return jsonable(client.get_order_book(token_id=str(token_id)))
    except Exception as exc:
        raise LiveOrderError(str(exc)) from exc
    finally:
        if owned:
            client.close()


def _submit_fak(
    *,
    token_id: str,
    price: float,
    size: float,
    side: str,
    config: Optional[dict[str, Any]] = None,
) -> Any:
    return _submit_order(
        token_id=token_id,
        price=price,
        size=size,
        side=side,
        order_type="FAK",
        config=config,
    )


def cancel_order(
    *,
    order_id: str,
    config: Optional[dict[str, Any]] = None,
    client: Optional[Any] = None,
) -> Any:
    from .env import trading_config

    cfg = dict(config or trading_config())
    if not cfg.get("live_orders"):
        raise LiveOrderError("LIVE_ORDERS is not true")
    owned = client is None
    if owned:
        client = _secure_client(cfg)
    try:
        response = client.cancel_order(order_id=str(order_id))
    except Exception as exc:  # noqa: BLE001
        raise LiveOrderError(str(exc)) from exc
    finally:
        if owned:
            client.close()
    payload = jsonable(response)
    if isinstance(payload, dict) and payload.get("ok") is False:
        raise LiveOrderError(str(payload.get("error") or payload.get("error_msg") or "cancel_rejected"))
    return payload


def _secure_client(cfg: dict[str, Any]) -> Any:
    key = str(cfg.get("private_key") or "")
    if not key:
        raise LiveOrderError("PRIVATE_KEY is empty")
    try:
        from polymarket.clients.secure import SecureClient
    except ImportError as exc:
        raise LiveOrderError("polymarket SDK is not installed") from exc

    credentials = None
    if cfg.get("api_key") and cfg.get("api_secret") and cfg.get("api_passphrase"):
        from polymarket.models.clob import ApiKeyCreds

        credentials = ApiKeyCreds(
            key=str(cfg["api_key"]),
            secret=str(cfg["api_secret"]),
            passphrase=str(cfg["api_passphrase"]),
        )
    return SecureClient.create(
        private_key=key,
        wallet=str(cfg.get("funder") or "") or None,
        credentials=credentials,
    )


@contextmanager
def order_session(config: dict[str, Any]) -> Iterator[Any]:
    """Reuse one authenticated client across an exit reconciliation cycle."""
    client = _secure_client(config)
    try:
        yield client
    finally:
        client.close()


def _submit_order(
    *,
    token_id: str,
    price: float,
    size: float,
    side: str,
    order_type: str,
    config: Optional[dict[str, Any]] = None,
    client: Optional[Any] = None,
) -> Any:
    from .env import trading_config

    cfg = dict(config or trading_config())
    if not cfg.get("live_orders") and not cfg.get("diurnal_live_submit"):
        raise LiveOrderError("LIVE_ORDERS is not true")
    owned = client is None
    if owned:
        client = _secure_client(cfg)
    try:
        signed = client.create_limit_order(
            token_id=str(token_id),
            price=float(price),
            size=float(size),
            side=str(side or "BUY").upper(),
        )
        signed = replace(signed, order_type=str(order_type or "FAK").upper())
        response = client.post_order(signed)
    except Exception as exc:  # noqa: BLE001
        raise LiveOrderError(str(exc)) from exc
    finally:
        if owned:
            client.close()
    payload = jsonable(response)
    if isinstance(payload, dict) and payload.get("ok") is False:
        raise LiveOrderError(str(payload.get("error") or payload.get("error_msg") or "order_rejected"))
    return payload
