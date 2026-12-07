import json

from src.engine import TradingEngine
from src.models import (
    Direction,
    Offset,
    OrderData,
    OrderStatus,
    Status,
    TradeData,
)
from src.strategies.base_strategy import BaseStrategy
from tests.route_config import same_gateway_routes


class RecoveryStrategy(BaseStrategy):
    def on_tick(self, tick):
        return


class RecoveryGateway:
    def __init__(self):
        self.latest_cursor = 10
        self.trades = []
        self.pending_orders = []
        self.requested_after = []

    def get_latest_trade_cursor(self, strategy_id):
        assert strategy_id == "RecoveryStrategy"
        return self.latest_cursor

    def iter_persisted_trades(self, strategy_id, after_id):
        assert strategy_id == "RecoveryStrategy"
        self.requested_after.append(after_id)
        yield from [trade for trade in self.trades if trade.trade_cursor > after_id]

    def get_pending_orders(self, strategy_id):
        assert strategy_id == "RecoveryStrategy"
        return list(self.pending_orders)


def write_positions(tmp_path):
    output = tmp_path / "output" / "RecoveryStrategy"
    output.mkdir(parents=True)
    (output / "positions.json").write_text(
        json.dumps(
            {
                "AAPL": {
                    "long": {"volume": 1, "yesterday_volume": 0},
                    "short": {"volume": 0, "yesterday_volume": 0},
                }
            }
        ),
        encoding="utf-8",
    )


def make_trade(cursor):
    return TradeData(
        symbol="AAPL",
        exchange="SMART",
        trade_id=f"exec-{cursor}",
        order_id="order-1",
        direction=Direction.BUY,
        offset=Offset.OPEN,
        price=100,
        volume=2,
        trade_time="2026-08-18T10:00:00Z",
        gateway_name="IB_PROXY",
        event_id=f"trade:ib:{cursor}",
        client_id="engine-01",
        strategy_id="RecoveryStrategy",
        trade_cursor=cursor,
    )


def make_pending_order():
    return OrderData(
        symbol="AAPL",
        exchange="SMART",
        order_id="order-1",
        direction=Direction.BUY,
        offset=Offset.OPEN,
        price=100,
        volume=5,
        traded=2,
        status=OrderStatus(Status.PARTTRADED),
        order_ref="order-1",
        gateway_name="IB_PROXY",
        client_id="engine-01",
        strategy_id="RecoveryStrategy",
        client_order_id="order-1",
    )


def test_recovery_baselines_cursor_without_replaying_trades_or_orders(
    tmp_path, monkeypatch
):
    monkeypatch.chdir(tmp_path)
    write_positions(tmp_path)
    engine = TradingEngine("unused")
    gateway = RecoveryGateway()
    engine.add_gateway("IB_PROXY", gateway)
    strategy = RecoveryStrategy(
        engine,
        "RecoveryStrategy",
        {"symbols": json.dumps(same_gateway_routes({"IB_PROXY": ["AAPL"]}))},
    )
    engine.strategy_manager.strategies[strategy.strategy_name] = strategy
    strategy.load_positions()
    strategy.set_trade_cursor("IB_PROXY", 5)
    gateway.trades.append(make_trade(10))
    gateway.pending_orders.append(make_pending_order())

    engine._recover_strategy_gateway(strategy, "IB_PROXY", rebaseline=True)

    assert strategy.get_trade_cursor("IB_PROXY") == 10
    assert strategy.pos_long("AAPL") == 1
    assert strategy.active_orders == {}
    assert gateway.requested_after == []

    gateway.latest_cursor = 11
    gateway.trades.append(make_trade(11))
    engine._recover_strategy_gateway(strategy, "IB_PROXY")

    assert gateway.requested_after == []
    assert strategy.get_trade_cursor("IB_PROXY") == 11
    assert strategy.pos_long("AAPL") == 1
    assert strategy.active_orders == {}


def test_live_trade_without_proxy_cursor_fails_closed(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    write_positions(tmp_path)
    engine = TradingEngine("unused")
    engine.active = True
    engine.add_gateway("IB_PROXY", RecoveryGateway())
    strategy = RecoveryStrategy(
        engine,
        "RecoveryStrategy",
        {"symbols": json.dumps(same_gateway_routes({"IB_PROXY": ["AAPL"]}))},
    )
    strategy.load_positions()
    strategy.active = True
    engine.strategy_manager.strategies[strategy.strategy_name] = strategy

    engine.strategy_manager.on_trade(make_trade(0))

    assert engine.active is False
    assert "missing durable cursor" in engine.fatal_error
    assert strategy.pos_long("AAPL") == 1
