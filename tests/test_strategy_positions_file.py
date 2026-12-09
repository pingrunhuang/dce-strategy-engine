import json
import sqlite3
from datetime import datetime
from unittest.mock import MagicMock

import pytest

from src.models import Direction, Offset, PositionData, TradeData
from src.errors import PositionFileMissingError
from src.strategies.base_strategy import BaseStrategy
import src.strategies.base_strategy as base_strategy_module
from tests.route_config import same_gateway_routes


class FilePositionStrategy(BaseStrategy):
    def on_tick(self, tick):
        return


def make_strategy(gateways):
    settings = {"symbols": json.dumps(same_gateway_routes(gateways))}
    return FilePositionStrategy(MagicMock(), "FilePositionStrategy", settings)


def freeze_base_strategy_time(monkeypatch, hour, minute):
    class FrozenDateTime:
        @classmethod
        def now(cls):
            return datetime(2026, 6, 29, hour, minute)

    monkeypatch.setattr(base_strategy_module, "datetime", FrozenDateTime)


def test_only_domestic_rh_instance_uses_today_yesterday_positions():
    strategy = make_strategy(
        {"RH_CN": ["sc2610"], "RH_GLOBAL": ["BRN2610"]}
    )

    assert strategy._uses_today_yesterday_positions("sc2610") is True
    assert strategy._uses_today_yesterday_positions("BRN2610") is False


def test_missing_positions_file_generates_zero_template_and_raises(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    monkeypatch.setenv("DCE_TRADING_DAY", "20260629")
    strategy = make_strategy({"CTP": ["au2608"], "IB_PROXY": ["AAPL"]})

    with pytest.raises(PositionFileMissingError):
        strategy.load_positions()

    with open("output/FilePositionStrategy/positions.json", "r", encoding="utf-8") as f:
        data = json.load(f)

    assert data == {
        "trading_day": "20260629",
        "au2608": {
            "long": {"volume": 0, "yesterday_volume": 0},
            "short": {"volume": 0, "yesterday_volume": 0},
        },
        "AAPL": {
            "long": {"volume": 0, "yesterday_volume": 0},
            "short": {"volume": 0, "yesterday_volume": 0},
        },
    }


def test_positions_file_loads_and_saves_with_non_ctp_yesterday_volume_zeroed(
    tmp_path, monkeypatch
):
    monkeypatch.chdir(tmp_path)
    monkeypatch.setenv("DCE_TRADING_DAY", "20260629")
    strategy = make_strategy({"CTP": ["au2608"], "IB_PROXY": ["AAPL"]})
    output_dir = tmp_path / "output" / "FilePositionStrategy"
    output_dir.mkdir(parents=True)
    positions_path = output_dir / "positions.json"
    positions_path.write_text(
        json.dumps(
            {
                "trading_day": "20260629",
                "au2608": {
                    "long": {"volume": 2, "yesterday_volume": 1},
                    "short": {"volume": 0, "yesterday_volume": 0},
                },
                "AAPL": {
                    "long": {"volume": 3, "yesterday_volume": 99},
                    "short": {"volume": 0, "yesterday_volume": 0},
                },
            }
        ),
        encoding="utf-8",
    )

    strategy.load_positions()

    assert strategy.pos_long("au2608") == 2
    assert strategy.yesterday_pos_long("au2608") == 1
    assert strategy.pos_long("AAPL") == 3
    assert strategy.yesterday_pos_long("AAPL") == 0

    strategy.process_trade(
        TradeData(
            symbol="AAPL",
            exchange="SMART",
            trade_id="t1",
            order_id="o1",
            direction=Direction.BUY,
            offset=Offset.OPEN,
            price=100,
            volume=1,
            trade_time="12:00:00",
                gateway_name="IB_PROXY",
                event_id="ib:t1",
                strategy_id="FilePositionStrategy",
            )
    )
    freeze_base_strategy_time(monkeypatch, 14, 0)
    strategy.save_positions()

    saved = json.loads(positions_path.read_text(encoding="utf-8"))
    assert saved["AAPL"] == {
        "long": {"volume": 4, "yesterday_volume": 0},
        "short": {"volume": 0, "yesterday_volume": 0},
    }
    assert saved["au2608"]["long"] == {"volume": 2, "yesterday_volume": 1}


@pytest.mark.parametrize(
    ("hour", "minute", "expected_long_yesterday", "expected_short_yesterday"),
    [
        (14, 59, 1, 0),
        (15, 0, 1, 0),
        (17, 59, 1, 0),
        (18, 0, 1, 0),
    ],
)
def test_save_positions_does_not_roll_ctp_today_to_yesterday_between_15_and_18(
    tmp_path,
    monkeypatch,
    hour,
    minute,
    expected_long_yesterday,
    expected_short_yesterday,
):
    monkeypatch.chdir(tmp_path)
    freeze_base_strategy_time(monkeypatch, hour, minute)
    strategy = make_strategy({"CTP": ["au2608"], "IB_PROXY": ["AAPL"]})
    monkeypatch.setenv("DCE_TRADING_DAY", "20260629")
    strategy._book_trading_day = "20260629"

    strategy.long_positions["au2608"] = PositionData(
        symbol="au2608",
        direction=Direction.BUY,
        volume=3,
        yesterday_volume=1,
        gateway_name="CTP",
    )
    strategy.long_positions["AAPL"] = PositionData(
        symbol="AAPL",
        direction=Direction.BUY,
        volume=5,
        yesterday_volume=99,
        gateway_name="IB_PROXY",
    )

    strategy.save_positions()

    saved = json.loads(
        (tmp_path / "output" / "FilePositionStrategy" / "positions.json").read_text(
            encoding="utf-8"
        )
    )
    assert saved["au2608"]["long"] == {
        "volume": 3,
        "yesterday_volume": expected_long_yesterday,
    }
    assert saved["au2608"]["short"] == {
        "volume": 0,
        "yesterday_volume": expected_short_yesterday,
    }
    assert saved["AAPL"]["long"] == {"volume": 5, "yesterday_volume": 0}

    restarted = make_strategy({"CTP": ["au2608"], "IB_PROXY": ["AAPL"]})
    restarted.load_positions()
    assert restarted.yesterday_pos_long("au2608") == expected_long_yesterday
    assert restarted.yesterday_pos_short("au2608") == expected_short_yesterday
    assert restarted.yesterday_pos_long("AAPL") == 0


def test_save_positions_collapses_simultaneous_long_and_short_to_net(
    tmp_path, monkeypatch
):
    monkeypatch.chdir(tmp_path)
    freeze_base_strategy_time(monkeypatch, 14, 0)
    strategy = make_strategy({"TAP": ["COMEX:F:GC:2612"]})
    symbol = "COMEX:F:GC:2612"
    strategy.long_positions[symbol] = PositionData(
        symbol=symbol,
        direction=Direction.BUY,
        volume=13,
        gateway_name="TAP",
    )
    strategy.short_positions[symbol] = PositionData(
        symbol=symbol,
        direction=Direction.SELL,
        volume=10,
        gateway_name="TAP",
    )

    strategy.save_positions()

    saved = json.loads(
        (tmp_path / "output" / "FilePositionStrategy" / "positions.json").read_text(
            encoding="utf-8"
        )
    )
    assert saved[symbol] == {
        "long": {"volume": 3, "yesterday_volume": 0},
        "short": {"volume": 0, "yesterday_volume": 0},
    }
    with sqlite3.connect(strategy.engine_state_file_path()) as connection:
        assert connection.execute(
            "SELECT name FROM sqlite_master WHERE name = 'strategy_positions'"
        ).fetchone() is None


@pytest.mark.parametrize(
    ("gateway", "symbol"),
    [("CTP", "ag2612"), ("RH_CN", "sc2610")],
)
def test_domestic_futures_load_and_save_preserve_dual_side_positions(
    tmp_path, monkeypatch, gateway, symbol
):
    monkeypatch.chdir(tmp_path)
    freeze_base_strategy_time(monkeypatch, 14, 0)
    strategy = make_strategy({gateway: [symbol]})
    output_dir = tmp_path / "output" / "FilePositionStrategy"
    output_dir.mkdir(parents=True)
    positions_path = output_dir / "positions.json"
    monkeypatch.setenv("DCE_TRADING_DAY", "20260629")
    positions_path.write_text(
        json.dumps(
            {
                "trading_day": "20260629",
                symbol: {
                    "long": {"volume": 2, "yesterday_volume": 1},
                    "short": {"volume": 15, "yesterday_volume": 10},
                }
            }
        ),
        encoding="utf-8",
    )

    strategy.load_positions()

    assert strategy.pos_long(symbol) == 2
    assert strategy.pos_short(symbol) == 15
    assert strategy.get_net_pos(symbol) == -13

    strategy.save_positions()
    assert json.loads(positions_path.read_text(encoding="utf-8"))[symbol] == {
        "long": {"volume": 2, "yesterday_volume": 1},
        "short": {"volume": 15, "yesterday_volume": 10},
    }


def test_ctp_trades_update_long_and_short_sides_by_offset():
    strategy = make_strategy({"CTP": ["ag2612"]})
    symbol = "ag2612"
    strategy.long_positions[symbol] = PositionData(
        symbol=symbol,
        direction=Direction.BUY,
        volume=5,
        yesterday_volume=3,
        gateway_name="CTP",
    )
    strategy.short_positions[symbol] = PositionData(
        symbol=symbol,
        direction=Direction.SELL,
        volume=7,
        yesterday_volume=4,
        gateway_name="CTP",
    )

    def apply(direction, offset, volume):
        strategy.on_trade(
            TradeData(
                symbol=symbol,
                exchange="SHFE",
                trade_id="",
                order_id="",
                direction=direction,
                offset=offset,
                price=8_000,
                volume=volume,
                trade_time="12:00:00",
                gateway_name="CTP",
            )
        )

    apply(Direction.BUY, Offset.OPEN, 2)
    apply(Direction.SELL, Offset.OPEN, 1)
    apply(Direction.SELL, Offset.CLOSEYESTERDAY, 2)
    apply(Direction.BUY, Offset.CLOSETODAY, 3)

    assert strategy.pos_long(symbol) == 5
    assert strategy.yesterday_pos_long(symbol) == 1
    assert strategy.pos_short(symbol) == 5
    assert strategy.yesterday_pos_short(symbol) == 4


def test_tap_strategy_order_drops_open_close_offset():
    strategy = make_strategy({"TAP": ["COMEX:F:GC:2612"]})

    strategy.send_order(
        "COMEX:F:GC:2612",
        Direction.BUY,
        Offset.OPEN,
        price=4_000,
        volume=1,
    )

    assert strategy.engine.send_order.call_args.args[4] is Offset.NONE


def test_on_position_does_not_overwrite_file_loaded_positions(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    strategy = make_strategy({"IB_PROXY": ["AAPL"]})
    output_dir = tmp_path / "output" / "FilePositionStrategy"
    output_dir.mkdir(parents=True)
    (output_dir / "positions.json").write_text(
        json.dumps(
            {
                "AAPL": {
                    "long": {"volume": 3, "yesterday_volume": 0},
                    "short": {"volume": 0, "yesterday_volume": 0},
                }
            }
        ),
        encoding="utf-8",
    )

    strategy.load_positions()
    strategy.on_position(
        PositionData(
            symbol="AAPL",
            direction=Direction.BUY,
            volume=10,
            gateway_name="IB_PROXY",
        )
    )

    assert strategy.pos_long("AAPL") == 3


def _ctp_close_trade(symbol, direction, volume, offset=Offset.CLOSE):
    return TradeData(
        symbol=symbol,
        exchange="DCE",
        trade_id="",
        order_id="",
        direction=direction,
        offset=offset,
        price=800,
        volume=volume,
        trade_time="12:00:00",
        gateway_name="CTP",
    )


def test_ctp_close_fill_consumes_yesterday_before_today():
    strategy = make_strategy({"CTP": ["i2701"]})
    symbol = "i2701"
    strategy.long_positions[symbol] = PositionData(
        symbol=symbol,
        direction=Direction.BUY,
        volume=5,
        yesterday_volume=3,
        gateway_name="CTP",
    )

    strategy.on_trade(_ctp_close_trade(symbol, Direction.SELL, 2))

    assert strategy.pos_long(symbol) == 3
    assert strategy.yesterday_pos_long(symbol) == 1


def test_ctp_close_fill_takes_remainder_from_today_after_yesterday():
    strategy = make_strategy({"CTP": ["i2701"]})
    symbol = "i2701"
    strategy.long_positions[symbol] = PositionData(
        symbol=symbol,
        direction=Direction.BUY,
        volume=5,
        yesterday_volume=3,
        gateway_name="CTP",
    )

    strategy.on_trade(_ctp_close_trade(symbol, Direction.SELL, 4))

    assert strategy.pos_long(symbol) == 1
    assert strategy.yesterday_pos_long(symbol) == 0


def test_rh_cn_close_fill_consumes_yesterday_before_today():
    strategy = make_strategy({"RH_CN": ["i2705"]})
    symbol = "i2705"
    strategy.long_positions[symbol] = PositionData(
        symbol=symbol,
        direction=Direction.BUY,
        volume=5,
        yesterday_volume=3,
        gateway_name="RH_CN",
    )
    strategy.on_trade(
        TradeData(
            symbol=symbol,
            exchange="DCE",
            trade_id="",
            order_id="",
            direction=Direction.SELL,
            offset=Offset.CLOSE,
            price=500,
            volume=2,
            trade_time="12:00:00",
            gateway_name="RH_CN",
        )
    )

    assert strategy.pos_long(symbol) == 3
    assert strategy.yesterday_pos_long(symbol) == 1


def test_rh_cn_closeyesterday_fill_uses_today_when_yesterday_is_zero():
    """RH proxy maps exchange Close flag 1 to CLOSEYESTERDAY."""
    strategy = make_strategy({"RH_CN": ["i2705"]})
    symbol = "i2705"
    strategy.long_positions[symbol] = PositionData(
        symbol=symbol,
        direction=Direction.BUY,
        volume=1,
        yesterday_volume=0,
        gateway_name="RH_CN",
    )
    strategy.on_trade(
        TradeData(
            symbol=symbol,
            exchange="DCE",
            trade_id="",
            order_id="",
            direction=Direction.SELL,
            offset=Offset.CLOSEYESTERDAY,
            price=642,
            volume=1,
            trade_time="11:12:15",
            gateway_name="RH_CN",
        )
    )

    assert strategy.pos_long(symbol) == 0
    assert strategy.yesterday_pos_long(symbol) == 0


def test_ctp_trading_day_change_rolls_today_into_yesterday(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    monkeypatch.setenv("DCE_TRADING_DAY", "20260630")
    strategy = make_strategy({"CTP": ["i2701"], "RH_CN": ["sc2610"]})
    strategy._book_trading_day = "20260629"
    strategy.long_positions["i2701"] = PositionData(
        symbol="i2701",
        direction=Direction.BUY,
        volume=5,
        yesterday_volume=3,
        gateway_name="CTP",
    )
    strategy.long_positions["sc2610"] = PositionData(
        symbol="sc2610",
        direction=Direction.BUY,
        volume=4,
        yesterday_volume=1,
        gateway_name="RH_CN",
    )

    strategy.roll_to_trading_day("20260630")

    assert strategy.yesterday_pos_long("i2701") == 5
    assert strategy.yesterday_pos_long("sc2610") == 4
    saved = json.loads(
        (tmp_path / "output" / "FilePositionStrategy" / "positions.json").read_text(
            encoding="utf-8"
        )
    )
    assert saved["trading_day"] == "20260630"
    assert saved["i2701"]["long"]["yesterday_volume"] == 5

    strategy.roll_to_trading_day("20260630")
    assert strategy.yesterday_pos_long("i2701") == 5


def test_missing_stored_trading_day_rolls_ctp_once_on_load(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    monkeypatch.setenv("DCE_TRADING_DAY", "20260630")
    strategy = make_strategy({"CTP": ["i2701"]})
    output_dir = tmp_path / "output" / "FilePositionStrategy"
    output_dir.mkdir(parents=True)
    positions_path = output_dir / "positions.json"
    positions_path.write_text(
        json.dumps(
            {
                "i2701": {
                    "long": {"volume": 5, "yesterday_volume": 3},
                    "short": {"volume": 0, "yesterday_volume": 0},
                }
            }
        ),
        encoding="utf-8",
    )

    strategy.load_positions()

    assert strategy.yesterday_pos_long("i2701") == 5
    saved = json.loads(positions_path.read_text(encoding="utf-8"))
    assert saved["trading_day"] == "20260630"

    restarted = make_strategy({"CTP": ["i2701"]})
    restarted.load_positions()
    assert restarted.yesterday_pos_long("i2701") == 5
