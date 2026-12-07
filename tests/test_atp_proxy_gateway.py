from unittest.mock import MagicMock

import pytest

from src.engine import TradingEngine
from src.gateways.atp_proxy import AtpProxyGateway
from src.models import (
    Direction,
    GatewayName,
    Offset,
    OrderData,
    OrderStatus,
    Status,
)


def make_gateway(**overrides):
    engine = MagicMock()
    engine.logger = MagicMock()
    config = {
        "ATP_PROXY_HOST": "127.0.0.1",
        "ATP_PROXY_PUB_PORT": 5585,
        "ATP_PROXY_REP_PORT": 5586,
        "ATP_PROXY_CLIENT_ID": "engine-test",
        "ATP_PROXY_STRATEGY_ID": "fallback",
        "ATP_PROXY_DEFAULT_EXCHANGE": "LME",
        "Symbols": ["NI3M-LME"],
    }
    config.update(overrides)
    return AtpProxyGateway(engine, config), engine


def test_connect_checks_readiness_and_subscribes(monkeypatch):
    gateway, _engine = make_gateway()
    monkeypatch.setattr(
        gateway,
        "ping",
        lambda: {
            "service": "atp-proxy",
            "ready": True,
            "database_ready": True,
        },
    )
    subscribe = MagicMock()
    monkeypatch.setattr(gateway, "_subscribe_symbols", subscribe)
    monkeypatch.setattr(gateway, "_unsubscribe_symbols", MagicMock())

    try:
        assert gateway.connect() is True
        assert gateway.is_connected() is True
        subscribe.assert_called_once_with()
    finally:
        gateway.close()


def test_connect_rejects_proxy_that_is_not_ready(monkeypatch):
    gateway, _engine = make_gateway()
    monkeypatch.setattr(
        gateway,
        "ping",
        lambda: {"service": "atp-proxy", "ready": False},
    )

    assert gateway.connect() is False
    assert gateway.is_connected() is False


def test_client_capability_config_is_applied():
    gateway, _engine = make_gateway(EnableMD=False, EnableTD=True)

    assert gateway.client_md_enabled is False
    assert gateway.client_td_enabled is True
    assert gateway.md_enabled is False
    assert gateway.td_enabled is True


def test_client_md_disabled_drops_broadcast_market_data():
    gateway, engine = make_gateway(EnableMD=False)

    gateway._process_event(
        "marketdata.ATP.NI3M-LME",
        "marketdata",
        {"symbol": "NI3M-LME", "last_price": 15000.0},
    )

    engine.put_tick.assert_not_called()


def test_ping_records_capabilities_and_td_guard_is_local(monkeypatch):
    gateway, _engine = make_gateway()
    command = MagicMock(
        return_value={
            "ready": True,
            "database_ready": True,
            "md_enabled": False,
            "td_enabled": False,
        }
    )
    monkeypatch.setattr(gateway, "_command_data", command)

    gateway.ping()

    assert gateway.md_enabled is False
    assert gateway.td_enabled is False
    command.reset_mock()
    with pytest.raises(RuntimeError, match="td_enabled=false"):
        gateway.query_account()
    command.assert_not_called()


def test_market_data_event_maps_to_engine_tick():
    gateway, engine = make_gateway()
    gateway._process_event(
        "marketdata.ATP.NI3M-LME",
        "marketdata",
        {
            "symbol": "NI3M-LME",
            "exchange": "LME",
            "last_price": 15000.0,
            "volume": 12,
            "open_interest": 100,
            "upper_limit": None,
            "lower_limit": None,
            "bid_price_1": 14999.0,
            "bid_volume_1": 2,
            "ask_price_1": 15001.0,
            "ask_volume_1": 3,
            "update_time": "10:01:02",
            "update_millisec": 1785376862000,
            "int_time": 100102123,
            "local_time": 1785376862125,
        },
    )

    tick = engine.put_tick.call_args.args[0]
    assert tick.symbol == "NI3M-LME"
    assert tick.exchange == "LME"
    assert tick.last_price == 15000.0
    assert tick.bid_price_1 == 14999.0
    assert tick.gateway_name == GatewayName.ATP.value


def test_order_trade_account_and_positions_map_to_engine_models():
    gateway, engine = make_gateway()
    order_payload = {
        "client_order_id": "nickel-1",
        "strategy_id": "NickelStrategy",
        "symbol": "NI3M-LME",
        "exchange": "LME",
        "order_id": "SYS-1",
        "order_ref": "8",
        "front_id": 1,
        "session_id": 2,
        "direction": "BUY",
        "offset": "OPEN",
        "price": 15000,
        "volume": 2,
        "traded": 1,
        "status": "PARTTRADED",
        "status_message": "part traded",
    }
    gateway._process_event("orders.account", "order", order_payload)
    gateway._process_event(
        "trades.account",
        "trade",
        {
            **order_payload,
            "trade_id": "TRADE-1",
            "trade_time": "10:02:03",
            "event_id": "atp:event-1",
            "account_id": "account",
            "client_id": "engine-test",
            "trading_day": "20260814",
            "trade_cursor": 31,
        },
    )
    gateway._process_event(
        "account.account",
        "account",
        {
            "account_id": "account",
            "currency": "USD",
            "balance": 100000,
            "available": 90000,
            "frozen": 1000,
        },
    )
    gateway._process_event(
        "positions.account",
        "positions",
        [
            {
                "symbol": "NI3M-LME",
                "direction": "LONG",
                "volume": 2,
                "yesterday_volume": 1,
            },
            {
                "symbol": "NI3M-LME",
                "direction": "SHORT",
                "volume": 1,
                "yesterday_volume": 0,
            },
        ],
    )

    order = engine.put_order.call_args.args[0]
    trade = engine.put_trade.call_args.args[0]
    account = engine.put_account.call_args.args[0]
    positions = [call.args[0] for call in engine.put_position.call_args_list]
    assert order.order_id == "nickel-1"
    assert order.status.value is Status.PARTTRADED
    assert order.front_id == 1
    assert order.client_id == ""
    assert order.strategy_id == "NickelStrategy"
    assert order.client_order_id == "nickel-1"
    assert order.broker_order_id == "SYS-1"
    assert trade.order_id == "nickel-1"
    assert trade.trade_id == "TRADE-1"
    assert trade.event_id == "atp:event-1"
    assert trade.account_id == "account"
    assert trade.client_id == "engine-test"
    assert trade.strategy_id == "NickelStrategy"
    assert trade.trading_day == "20260814"
    assert trade.trade_cursor == 31
    assert account.currency == "USD"
    assert [position.direction for position in positions] == [
        Direction.BUY,
        Direction.SELL,
    ]


def test_send_order_passes_strategy_identity_and_returns_client_order_id(
    monkeypatch,
):
    gateway, _engine = make_gateway()
    gateway.connected = True
    requests = []

    def command(action, payload=None):
        requests.append((action, payload))
        return {
            "accepted": True,
            "client_order_id": payload["client_order_id"],
        }

    monkeypatch.setattr(gateway, "_command_data", command)
    order_id = gateway.send_order(
        "NI3M-LME",
        15000,
        2,
        Direction.BUY,
        Offset.OPEN,
        strategy_id="NickelStrategy",
    )

    assert order_id.startswith("NickelStrategy-")
    action, payload = requests[0]
    assert action == "place_order"
    assert payload["client_id"] == "engine-test"
    assert payload["strategy_id"] == "NickelStrategy"
    assert payload["client_order_id"] == order_id
    assert payload["exchange"] == "LME"


def test_send_order_rejects_missing_offset(monkeypatch):
    gateway, _engine = make_gateway()
    gateway.connected = True
    command = MagicMock()
    monkeypatch.setattr(gateway, "_command_data", command)

    assert (
        gateway.send_order(
            "NI3M-LME",
            15000,
            1,
            Direction.BUY,
            Offset.NONE,
            strategy_id="NickelStrategy",
        )
        == ""
    )
    command.assert_not_called()


def test_cancel_order_uses_persisted_client_order_identity(monkeypatch):
    gateway, _engine = make_gateway()
    gateway._order_strategy["nickel-1"] = "NickelStrategy"
    command = MagicMock(return_value={"accepted": True})
    monkeypatch.setattr(gateway, "_command_data", command)
    order = OrderData(
        symbol="NI3M-LME",
        exchange="LME",
        order_id="nickel-1",
        direction=Direction.BUY,
        offset=Offset.OPEN,
        price=15000,
        volume=1,
        traded=0,
        status=OrderStatus(Status.SUBMITTED),
        order_ref="8",
        gateway_name="ATP",
    )

    gateway.cancel_order(order)

    action, payload = command.call_args.args
    assert action == "cancel_order"
    assert payload["client_order_id"] == "nickel-1"
    assert payload["strategy_id"] == "NickelStrategy"


def test_queries_emit_snapshots_and_sync_markers(monkeypatch):
    gateway, engine = make_gateway()
    responses = {
        "get_account": {
            "account_id": "account",
            "balance": 100,
            "available": 90,
            "frozen": 10,
            "currency": "USD",
        },
        "get_positions": [
            {
                "symbol": "NI3M-LME",
                "direction": "LONG",
                "volume": 1,
            }
        ],
        "get_orders": [],
    }
    monkeypatch.setattr(
        gateway,
        "_command_data",
        lambda action, payload=None: responses[action],
    )

    gateway.query_account()
    gateway.query_position()
    gateway.query_order()

    engine.put_account.assert_called_once()
    engine.put_account_sync_done.assert_called_once_with("ATP")
    engine.put_position.assert_called_once()
    assert engine.put_position.call_args.args[0].is_query_snapshot is True
    engine.put_position_query_sync_done.assert_called_once_with("ATP", "")


def test_failed_position_query_does_not_signal_completion(monkeypatch):
    gateway, engine = make_gateway()
    monkeypatch.setattr(
        gateway,
        "_command_data",
        MagicMock(side_effect=RuntimeError("position query failed")),
    )

    gateway.query_position()

    engine.put_position.assert_not_called()
    engine.put_position_query_sync_done.assert_not_called()
    engine.logger.error.assert_called_once()


def test_engine_passes_strategy_identity_only_to_atp_gateway():
    engine = TradingEngine(strategies_dir="unused")
    atp = MagicMock()
    atp.is_connected.return_value = True
    atp.send_order.return_value = "order-1"
    engine.add_gateway(GatewayName.ATP, atp)

    result = engine.send_order(
        "NI3M-LME",
        15000,
        1,
        Direction.BUY,
        Offset.OPEN,
        GatewayName.ATP.value,
        strategy_id="NickelStrategy",
    )

    assert result == "order-1"
    atp.send_order.assert_called_once_with(
        "NI3M-LME",
        15000,
        1,
        Direction.BUY,
        Offset.OPEN,
        strategy_id="NickelStrategy",
    )


def test_td_disconnected_halts_and_ignores_td_ready():
    gateway, engine = make_gateway()
    gateway.connected = True

    gateway._process_event(
        "status.ATP",
        "status",
        {"status": "TD_DISCONNECTED", "reason": 8193, "message": "heartbeat timeout"},
    )

    engine.halt_trader_session.assert_called_once()
    reason = engine.halt_trader_session.call_args.args[1]
    assert "TD_DISCONNECTED" in reason
    assert "8193" in reason
    assert "heartbeat timeout" in reason
    assert gateway.connected is False
    assert gateway._trader_session_halted is True
    assert gateway.active is False
    assert gateway._stop_event.is_set()

    gateway._process_event("status.ATP", "status", {"status": "TD_READY"})

    engine.halt_trader_session.assert_called_once()
    assert gateway.connected is False


def test_md_disconnected_does_not_halt_atp():
    gateway, engine = make_gateway()
    gateway.connected = True

    gateway._process_event(
        "status.ATP",
        "status",
        {"status": "MD_DISCONNECTED"},
    )

    engine.halt_trader_session.assert_not_called()
    assert gateway.connected is False
    assert gateway._trader_session_halted is False
