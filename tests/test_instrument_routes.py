import json
from unittest.mock import MagicMock

import pytest

from src.engine import TradingEngine
from src.instrument_routes import InstrumentRouteConfigError
from src.models import Direction, Offset, TickData, TradeData
from src.strategies.base_strategy import BaseStrategy
from src.strategies.strategy_manager import StrategyManager
from run_engine import run


class RouteStrategy(BaseStrategy):
    def on_tick(self, tick: TickData) -> None:
        pass


def route_settings():
    return {
        "symbols": json.dumps({
            "ag2612": {
                "tick_size": 1,
                "md": {"gateway": "CTP", "symbol": "ag2612"},
                "td": {"gateway": "RH_CN", "symbol": "sil21612"},
            }
        })
    }


def test_role_aware_route_is_backward_compatible_at_strategy_api():
    strategy = RouteStrategy(MagicMock(), "SilverStrategy", route_settings())

    assert strategy.symbols() == ["ag2612"]
    assert strategy.get_md_gateway("ag2612") == "CTP"
    assert strategy.get_md_symbol("ag2612") == "ag2612"
    assert strategy.get_gateway("ag2612") == "RH_CN"
    assert strategy.get_td_symbol("ag2612") == "sil21612"
    assert strategy.md_gateways() == ["CTP"]
    assert strategy.gateways() == ["RH_CN"]
    assert strategy.resolve_td_symbol("RH_CN", "sil21612") == "ag2612"


def test_engine_translates_canonical_symbol_before_td_gateway_send():
    engine = TradingEngine(strategies_dir="unused")
    gateway = MagicMock()
    gateway.is_connected.return_value = True
    gateway.send_order.return_value = "order-1"
    strategy = RouteStrategy(engine, "SilverStrategy", route_settings())
    engine.strategy_manager.strategies[strategy.strategy_name] = strategy
    engine.add_gateway("RH_CN", gateway)

    result = strategy.send_order(
        "ag2612",
        Direction.BUY,
        Offset.OPEN,
        8000,
        1,
    )

    assert result == "order-1"
    assert gateway.send_order.call_args.args[0] == "sil21612"


def test_validation_error_identifies_strategy_symbol_and_field():
    with pytest.raises(InstrumentRouteConfigError) as raised:
        RouteStrategy(
            MagicMock(),
            "SilverStrategy",
            {
                "symbols": json.dumps({
                    "ag2612": {
                        "md": {"gateway": "CTP", "symbol": "ag2612"},
                        "td": {"gateway": "", "symbol": "sil21612"},
                    }
                })
            },
        )

    message = str(raised.value)
    assert "strategy=SilverStrategy" in message
    assert "symbol=ag2612" in message
    assert "field=td.gateway" in message


@pytest.mark.parametrize(
    "symbols",
    [
        json.dumps({"CTP": ["ag2612"]}),
        "ag2612, ag2613",
    ],
)
def test_legacy_symbols_formats_are_rejected(symbols):
    with pytest.raises(InstrumentRouteConfigError) as raised:
        RouteStrategy(
            MagicMock(),
            "SilverStrategy",
            {"symbols": symbols},
        )

    assert "strategy=SilverStrategy" in str(raised.value)


def test_validation_error_identifies_conflicting_native_symbol():
    with pytest.raises(InstrumentRouteConfigError) as raised:
        RouteStrategy(
            MagicMock(),
            "SilverStrategy",
            {
                "symbols": json.dumps({
                    "ag2612": {
                        "md": {"gateway": "CTP", "symbol": "ag2612"},
                        "td": {"gateway": "RH_CN", "symbol": "sil21612"},
                    },
                    "ag2613": {
                        "md": {"gateway": "CTP", "symbol": "ag2613"},
                        "td": {"gateway": "RH_CN", "symbol": "sil21612"},
                    },
                })
            },
        )

    message = str(raised.value)
    assert "strategy=SilverStrategy" in message
    assert "symbol=ag2613" in message
    assert "native_symbol=sil21612" in message
    assert "conflicts_with_symbol=ag2612" in message


def test_rh_native_trade_updates_canonical_strategy_position(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    manager = StrategyManager(MagicMock(), "unused")
    strategy = RouteStrategy(MagicMock(), "SilverStrategy", route_settings())
    strategy.active = True
    strategy._positions_loaded = True
    manager.strategies[strategy.strategy_name] = strategy
    trade = TradeData(
        symbol="sil21612",
        exchange="SHFE",
        trade_id="trade-1",
        order_id="order-1",
        direction=Direction.BUY,
        offset=Offset.OPEN,
        price=8000,
        volume=2,
        trade_time="12:00:00",
        gateway_name="RH_CN",
        event_id="rh:event-1",
        strategy_id="SilverStrategy",
    )

    manager.on_trade(trade)

    assert strategy.get_net_pos("ag2612") == 2
    assert strategy.long_positions["ag2612"].gateway_name == "RH_CN"
    assert "sil21612" not in strategy.long_positions


def test_startup_disabled_gateway_error_identifies_exact_symbol(tmp_path, monkeypatch):
    config_path = tmp_path / "config.ini"
    config_path.write_text(
        """[SilverStrategy]
symbols = {"ag2612": {"md": {"gateway": "CTP", "symbol": "ag2612"}, "td": {"gateway": "RH_CN", "symbol": "sil21612"}}}
""",
        encoding="utf-8",
    )
    monkeypatch.setenv("ENABLE_CTP", "true")
    monkeypatch.setenv("ENABLE_RH_CN", "false")

    with pytest.raises(ValueError) as raised:
        run(str(config_path))

    message = str(raised.value)
    assert "strategy=SilverStrategy" in message
    assert "symbol=ag2612" in message
    assert "field=td.gateway" in message
    assert "gateway=RH_CN" in message
    assert "native_symbol=sil21612" in message
    assert "ENABLE_RH_CN" in message
