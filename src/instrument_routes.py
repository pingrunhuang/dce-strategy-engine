from __future__ import annotations

import json
from dataclasses import dataclass
from typing import Any, Dict, Optional


@dataclass(frozen=True)
class GatewayInstrument:
    gateway: str
    symbol: str


@dataclass(frozen=True)
class InstrumentRoute:
    symbol: str
    md: GatewayInstrument
    td: GatewayInstrument
    tick_size: Optional[float] = None


class InstrumentRouteConfigError(ValueError):
    pass


def _error(strategy_name: str, symbol: str, detail: str) -> InstrumentRouteConfigError:
    return InstrumentRouteConfigError(
        "symbols config invalid: "
        f"strategy={strategy_name} symbol={symbol or '<unknown>'} {detail}"
    )


def _tick_size(value: Any, strategy_name: str, symbol: str) -> Optional[float]:
    if value is None:
        return None
    try:
        parsed = float(value)
    except (TypeError, ValueError) as exc:
        raise _error(strategy_name, symbol, f"field=tick_size value={value!r} must be numeric") from exc
    if parsed <= 0:
        raise _error(strategy_name, symbol, f"field=tick_size value={value!r} must be > 0")
    return parsed


def _endpoint(
    value: Any,
    *,
    role: str,
    strategy_name: str,
    canonical_symbol: str,
) -> GatewayInstrument:
    if not isinstance(value, dict):
        raise _error(
            strategy_name,
            canonical_symbol,
            f"field={role} value={value!r} must be an object",
        )
    gateway = str(value.get("gateway") or "").strip().upper()
    native_symbol = str(value.get("symbol") or canonical_symbol).strip()
    if not gateway:
        raise _error(strategy_name, canonical_symbol, f"field={role}.gateway is required")
    if not native_symbol:
        raise _error(strategy_name, canonical_symbol, f"field={role}.symbol is required")
    return GatewayInstrument(gateway=gateway, symbol=native_symbol)


def _new_route(symbol: str, value: Dict[str, Any], strategy_name: str) -> InstrumentRoute:
    allowed = {"md", "td", "tick_size"}
    unknown = sorted(set(value) - allowed)
    if unknown:
        raise _error(strategy_name, symbol, f"unknown_fields={unknown}")

    md_value = value.get("md")
    td_value = value.get("td")
    if md_value is None:
        raise _error(strategy_name, symbol, "field=md is required")
    if td_value is None:
        raise _error(strategy_name, symbol, "field=td is required")

    return InstrumentRoute(
        symbol=symbol,
        md=_endpoint(md_value, role="md", strategy_name=strategy_name, canonical_symbol=symbol),
        td=_endpoint(td_value, role="td", strategy_name=strategy_name, canonical_symbol=symbol),
        tick_size=_tick_size(value.get("tick_size"), strategy_name, symbol),
    )


def parse_instrument_routes(raw: str, strategy_name: str) -> Dict[str, InstrumentRoute]:
    """Parse strict canonical-symbol to MD/TD route objects."""
    if not str(raw or "").strip():
        return {}
    try:
        mapping = json.loads(raw)
    except json.JSONDecodeError as exc:
        raise _error(strategy_name, "", f"json_error={exc.msg} position={exc.pos}") from exc
    if not isinstance(mapping, dict):
        raise _error(strategy_name, "", "top-level value must be an object")

    routes: Dict[str, InstrumentRoute] = {}
    reverse: Dict[tuple[str, str, str], str] = {}

    def add(route: InstrumentRoute) -> None:
        if not route.symbol:
            raise _error(strategy_name, route.symbol, "canonical symbol must not be empty")
        previous = routes.get(route.symbol)
        if previous is not None:
            raise _error(
                strategy_name,
                route.symbol,
                f"duplicate canonical symbol previous={previous!r} incoming={route!r}",
            )
        for role, endpoint in (("md", route.md), ("td", route.td)):
            key = (role, endpoint.gateway, endpoint.symbol)
            owner = reverse.get(key)
            if owner is not None and owner != route.symbol:
                raise _error(
                    strategy_name,
                    route.symbol,
                    f"field={role} gateway={endpoint.gateway} native_symbol={endpoint.symbol} "
                    f"conflicts_with_symbol={owner}",
                )
            reverse[key] = route.symbol
        routes[route.symbol] = route

    for key, value in mapping.items():
        symbol = str(key).strip()
        if isinstance(value, dict):
            if not symbol:
                raise _error(strategy_name, "", "canonical symbol must not be empty")
            add(_new_route(symbol, value, strategy_name))
        else:
            raise _error(
                strategy_name,
                symbol,
                f"value={value!r} must be a route object with md and td fields",
            )
    return routes
