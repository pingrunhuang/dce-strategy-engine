import json
from unittest.mock import MagicMock

from src.models import (
    AccountData,
    Direction,
    Offset,
    OrderData,
    OrderStatus,
    PositionData,
    Status,
    TickData,
    TradeData,
)
from src.strategies.base_strategy import BaseStrategy
from src.strategies.strategy_manager import StrategyManager
from tests.route_config import same_gateway_routes


class RecordingStrategy(BaseStrategy):
    def __init__(self, engine, name, settings):
        super().__init__(engine, name, settings)
        self.active = True
        self.ticks = []
        self.orders = []
        self.trades = []
        self.accounts = []
        self.positions = []

    def on_tick(self, tick):
        self.ticks.append(tick)

    def on_order(self, order):
        self.orders.append(order)

    def on_trade(self, trade):
        self.trades.append(trade)

    def process_trade(self, trade):
        self.on_trade(trade)
        return True

    def on_account(self, account):
        self.accounts.append(account)

    def on_position(self, position):
        self.positions.append(position)


class AllPositionStrategy(RecordingStrategy):
    receive_all_positions = True

    def gateways(self):
        return ["IB_PROXY"]


def make_manager():
    manager = StrategyManager(MagicMock(), "unused")
    manager.strategies = {
        "AuStrategy": RecordingStrategy(
            MagicMock(),
            "AuStrategy",
            {"symbols": json.dumps(same_gateway_routes({"IB_PROXY": ["FUT:GC:202608:COMEX:100:GC"]}))},
        ),
        "GcStrategy": RecordingStrategy(
            MagicMock(),
            "GcStrategy",
            {"symbols": json.dumps(same_gateway_routes({"IB_PROXY": ["FUT:GC:202610:COMEX:100:GC"]}))},
        ),
    }
    return manager


def test_position_is_only_dispatched_to_matching_strategy():
    manager = make_manager()
    position = PositionData(
        symbol="FUT:GC:202608:COMEX:100:GC",
        direction=Direction.BUY,
        volume=1,
        gateway_name="IB_PROXY",
    )

    manager.on_position(position)

    assert manager.strategies["AuStrategy"].positions == [position]
    assert manager.strategies["GcStrategy"].positions == []


def test_symbol_events_require_matching_symbol_and_gateway():
    manager = make_manager()
    symbol = "FUT:GC:202608:COMEX:100:GC"
    tick = TickData(
        symbol=symbol,
        exchange="COMEX",
        last_price=3000,
        volume=1,
        open_interest=0,
        upper_limit=0,
        lower_limit=0,
        update_time="12:00:00",
        update_millisec=0,
        int_time=120000000,
        gateway_name="IB_PROXY",
    )
    order = OrderData(
        symbol=symbol,
        exchange="COMEX",
        order_id="1",
        direction=Direction.BUY,
        offset=Offset.OPEN,
        price=3000,
        volume=1,
        traded=0,
        status=OrderStatus(Status.SUBMITTED),
        order_ref="1",
        gateway_name="IB_PROXY",
        strategy_id="AuStrategy",
    )
    trade = TradeData(
        symbol=symbol,
        exchange="COMEX",
        trade_id="1",
        order_id="1",
        direction=Direction.BUY,
        offset=Offset.OPEN,
        price=3000,
        volume=1,
        trade_time="12:00:00",
        gateway_name="IB_PROXY",
        strategy_id="AuStrategy",
    )

    manager.on_tick(tick)
    manager.on_order(order)
    manager.on_trade(trade)

    au = manager.strategies["AuStrategy"]
    gc = manager.strategies["GcStrategy"]
    assert au.ticks == [tick]
    assert au.orders == [order]
    assert au.trades == [trade]
    assert gc.ticks == []
    assert gc.orders == []
    assert gc.trades == []

    tick.gateway_name = "CTP"
    manager.on_tick(tick)
    assert au.ticks == [tick]


def test_split_md_td_routes_native_symbols_back_to_canonical_symbol():
    manager = StrategyManager(MagicMock(), "unused")
    strategy = RecordingStrategy(
        MagicMock(),
        "SilverStrategy",
        {
            "symbols": json.dumps({
                "ag2612": {
                    "md": {"gateway": "CTP", "symbol": "ag2612"},
                    "td": {"gateway": "RH_CN", "symbol": "sil21612"},
                    "tick_size": 1,
                }
            })
        },
    )
    manager.strategies = {"SilverStrategy": strategy}
    tick = TickData(
        symbol="ag2612",
        exchange="SHFE",
        last_price=8000,
        volume=1,
        open_interest=0,
        upper_limit=0,
        lower_limit=0,
        update_time="12:00:00",
        update_millisec=0,
        int_time=120000000,
        gateway_name="CTP",
    )
    order = OrderData(
        symbol="sil21612",
        exchange="SHFE",
        order_id="order-1",
        direction=Direction.BUY,
        offset=Offset.OPEN,
        price=8000,
        volume=1,
        traded=0,
        status=OrderStatus(Status.SUBMITTED),
        order_ref="1",
        gateway_name="RH_CN",
        strategy_id="SilverStrategy",
    )
    trade = TradeData(
        symbol="sil21612",
        exchange="SHFE",
        trade_id="trade-1",
        order_id="order-1",
        direction=Direction.BUY,
        offset=Offset.OPEN,
        price=8000,
        volume=1,
        trade_time="12:00:01",
        gateway_name="RH_CN",
        strategy_id="SilverStrategy",
    )

    manager.on_tick(tick)
    manager.on_order(order)
    manager.on_trade(trade)

    assert strategy.ticks[0].symbol == "ag2612"
    assert strategy.orders[0].symbol == "ag2612"
    assert strategy.orders[0].gateway_symbol == "sil21612"
    assert strategy.trades[0].symbol == "ag2612"
    assert strategy.trades[0].gateway_symbol == "sil21612"


def test_same_symbol_is_routed_only_to_owning_strategy():
    manager = StrategyManager(MagicMock(), "unused")
    settings = {
        "symbols": json.dumps(same_gateway_routes({"IB_PROXY": ["AAPL"]})),
    }
    manager.strategies = {
        "StrategyA": RecordingStrategy(MagicMock(), "StrategyA", settings),
        "StrategyB": RecordingStrategy(MagicMock(), "StrategyB", settings),
    }
    trade = TradeData(
        symbol="AAPL",
        exchange="SMART",
        trade_id="trade-1",
        order_id="order-1",
        direction=Direction.BUY,
        offset=Offset.OPEN,
        price=100,
        volume=1,
        trade_time="12:00:00",
        gateway_name="IB_PROXY",
        event_id="ib:event-1",
        strategy_id="StrategyA",
    )
    order = OrderData(
        symbol="AAPL",
        exchange="SMART",
        order_id="order-1",
        direction=Direction.BUY,
        offset=Offset.OPEN,
        price=100,
        volume=1,
        traded=0,
        status=OrderStatus(Status.SUBMITTED),
        order_ref="order-1",
        gateway_name="IB_PROXY",
        strategy_id="StrategyA",
    )

    manager.on_order(order)
    manager.on_trade(trade)

    assert manager.strategies["StrategyA"].orders == [order]
    assert manager.strategies["StrategyA"].trades == [trade]
    assert manager.strategies["StrategyB"].orders == []
    assert manager.strategies["StrategyB"].trades == []


def test_unknown_or_missing_trade_owner_is_not_broadcast(tmp_path):
    manager = make_manager()
    manager.unroutable_events_path = str(tmp_path / "unroutable.jsonl")
    symbol = "FUT:GC:202608:COMEX:100:GC"
    base = TradeData(
        symbol=symbol,
        exchange="COMEX",
        trade_id="trade-1",
        order_id="order-1",
        direction=Direction.BUY,
        offset=Offset.OPEN,
        price=3000,
        volume=1,
        trade_time="12:00:00",
        gateway_name="IB_PROXY",
        event_id="ib:event-1",
        strategy_id="MissingStrategy",
    )

    manager.on_trade(base)
    base.strategy_id = ""
    manager.on_trade(base)

    assert manager.strategies["AuStrategy"].trades == []
    assert manager.strategies["GcStrategy"].trades == []
    assert manager.unroutable_trade_count == 2
    records = [
        json.loads(line)
        for line in (tmp_path / "unroutable.jsonl").read_text().splitlines()
    ]
    assert [record["reason"] for record in records] == [
        "unknown_strategy_id",
        "missing_strategy_id",
    ]


def test_account_is_dispatched_only_to_strategies_using_gateway():
    manager = make_manager()
    account = AccountData(
        account_id="DU123",
        balance=100000,
        frozen=0,
        available=100000,
        gateway_name="IB_PROXY",
    )

    manager.on_account(account)

    assert manager.strategies["AuStrategy"].accounts == [account]
    assert manager.strategies["GcStrategy"].accounts == [account]


def test_all_position_strategy_receives_unconfigured_symbols():
    manager = StrategyManager(MagicMock(), "unused")
    manager.strategies = {
        "AllPositions": AllPositionStrategy(
            MagicMock(),
            "AllPositions",
            {"symbols": json.dumps(same_gateway_routes({"IB_PROXY": []}))},
        ),
    }
    position = PositionData(
        symbol="UNCONFIGURED",
        direction=Direction.BUY,
        volume=1,
        gateway_name="IB_PROXY",
    )

    manager.on_position(position)

    assert manager.strategies["AllPositions"].positions == [position]
