from unittest.mock import MagicMock, patch

import pytest

from src.gateways.tap import TapGateway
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


def make_gateway():
    engine = MagicMock()
    engine.logger = MagicMock()
    gateway = TapGateway(engine)
    gateway._apply_config(
        {
            "ZMQ_HOST": "tap-proxy",
            "ZMQ_PUB_PORT": 5575,
            "ZMQ_REP_PORT": 5576,
            "ClientID": "engine-01",
            "StrategyID": "nickel",
            "Symbols": ["lme:f:ni:3m"],
        }
    )
    return gateway, engine


def test_config_uses_proxy_endpoints_and_canonical_symbols():
    gateway, _ = make_gateway()

    assert gateway.host == "tap-proxy"
    assert gateway.pub_port == 5575
    assert gateway.rep_port == 5576
    assert gateway.symbols == ["LME:F:NI:3M"]


def test_client_capability_config_is_applied():
    gateway, _engine = make_gateway()

    gateway._apply_config({"EnableMD": False, "EnableTD": True})

    assert gateway.client_md_enabled is False
    assert gateway.client_td_enabled is True
    assert gateway.md_enabled is False
    assert gateway.td_enabled is True


def test_client_md_disabled_drops_broadcast_market_data():
    gateway, engine = make_gateway()
    gateway._apply_config({"EnableMD": False, "EnableTD": True})

    gateway._process_event(
        "marketdata.TAP.LME:F:NI:3M",
        "marketdata",
        {"symbol": "LME:F:NI:3M", "last_price": 15000.0},
    )

    engine.put_tick.assert_not_called()


def test_ping_records_capabilities_and_md_guard_is_local(monkeypatch):
    gateway, _engine = make_gateway()
    send = MagicMock(return_value={"status": "ok"})
    monkeypatch.setattr(gateway, "_send_command", send)
    monkeypatch.setattr(
        gateway,
        "_command_data",
        MagicMock(
            return_value={
                "ready": True,
                "database_ready": True,
                "md_enabled": False,
                "td_enabled": True,
            }
        ),
    )

    assert gateway.ping() is True
    assert gateway.md_enabled is False
    assert gateway.td_enabled is True
    send.reset_mock()
    with pytest.raises(RuntimeError, match="md_enabled=false"):
        gateway._subscribe_symbols()
    send.assert_not_called()


def test_market_data_event_is_converted_to_engine_tick():
    gateway, engine = make_gateway()

    gateway._process_event(
        "marketdata.TAP.LME:F:NI:3M",
        "marketdata",
        {
            "symbol": "LME:F:NI:3M",
            "exchange": "LME",
            "last_price": 15_000,
            "volume": 10,
            "open_interest": 100,
            "bid_price_1": 14_995,
            "bid_volume_1": 1,
            "ask_price_1": 15_005,
            "ask_volume_1": 2,
            "exchange_time": "2026-07-29 10:30:01.123",
            "exchange_timestamp": 1_785_291_401_123,
            "local_time": 1_785_291_401_200,
        },
    )

    tick = engine.put_tick.call_args.args[0]
    assert isinstance(tick, TickData)
    assert tick.symbol == "LME:F:NI:3M"
    assert tick.int_time == 103001123
    assert tick.gateway_name == "TAP"


def test_trade_event_maps_stable_identity_metadata():
    gateway, engine = make_gateway()
    payload = {
        "symbol": "LME:F:NI:3M",
        "exchange": "LME",
        "trade_id": "trade-1",
        "client_order_id": "nickel-1",
        "direction": "BUY",
        "price": 15_000,
        "volume": 1,
        "trade_time": "10:30:01",
        "event_id": "tap:event-1",
        "account_id": "TAP-ACCOUNT",
        "client_id": "engine-01",
        "strategy_id": "nickel",
        "trading_day": "20260814",
        "trade_cursor": 23,
    }

    gateway._process_event("trades.TAP-ACCOUNT", "trade", payload)

    trade = engine.put_trade.call_args.args[0]
    assert isinstance(trade, TradeData)
    assert trade.event_id == "tap:event-1"
    assert trade.account_id == "TAP-ACCOUNT"
    assert trade.client_id == "engine-01"
    assert trade.strategy_id == "nickel"
    assert trade.trading_day == "20260814"
    assert trade.trade_cursor == 23
    assert trade.offset is Offset.NONE


def test_unowned_trade_logging_distinguishes_foreign_and_invalid_identity():
    gateway, engine = make_gateway()
    gateway._process_event(
        "trades.TAP-ACCOUNT",
        "trade",
        {
            "client_id": "another-engine",
            "strategy_id": "SomeStrategy",
            "event_id": "tap:foreign",
        },
    )

    engine.put_trade.assert_not_called()
    gateway.logger.debug.assert_called_once()
    gateway.logger.error.assert_not_called()

    gateway.logger.reset_mock()
    gateway._process_event(
        "trades.TAP-ACCOUNT",
        "trade",
        {
            "client_id": "engine-01",
            "strategy_id": "",
            "event_id": "tap:invalid",
        },
    )

    gateway.logger.error.assert_called_once()
    gateway.logger.debug.assert_not_called()


def test_send_and_cancel_order_use_persistent_proxy_identity():
    gateway, _ = make_gateway()
    gateway.connected = True
    gateway._send_command = MagicMock(
        return_value={
            "schema_version": 1,
            "status": "ok",
            "data": {"accepted": True, "client_order_id": "nickel-fixed"},
            "error": None,
        }
    )

    with patch("src.gateways.tap.uuid.uuid4") as uuid4:
        uuid4.return_value.hex = "fixed"
        order_id = gateway.send_order(
            "LME:F:NI:3M",
            15_000,
            1,
            Direction.BUY,
            strategy_id="NickelStrategy",
        )

    assert order_id == "nickel-fixed"
    action, payload = gateway._send_command.call_args.args
    assert action == "place_order"
    assert payload["client_id"] == "engine-01"
    assert payload["strategy_id"] == "NickelStrategy"
    assert payload["client_order_id"] == "NickelStrategy-fixed"
    assert payload["symbol"] == "LME:F:NI:3M"
    assert "offset" not in payload

    gateway._send_command.reset_mock()
    gateway._send_command.return_value = {
        "schema_version": 1,
        "status": "ok",
        "data": {"accepted": True},
        "error": None,
    }
    gateway.cancel_order(
        OrderData(
            symbol="LME:F:NI:3M",
            exchange="LME",
            order_id=order_id,
            direction=Direction.BUY,
            offset=Offset.NONE,
            price=15_000,
            volume=1,
            traded=0,
            status=OrderStatus(Status.SUBMITTED),
            order_ref=order_id,
            gateway_name="TAP",
            strategy_id="NickelStrategy",
        ),
        strategy_id="NickelStrategy",
    )
    action, payload = gateway._send_command.call_args.args
    assert action == "cancel_order"
    assert payload["client_order_id"] == "nickel-fixed"
    assert payload["strategy_id"] == "NickelStrategy"


def test_snapshot_queries_emit_models_and_sync_signals():
    gateway, engine = make_gateway()
    responses = {
        "get_account": {
            "schema_version": 1,
            "status": "ok",
            "data": {
                "account_id": "TAP-ACCOUNT",
                "balance": 100_000,
                "frozen": 2_500,
                "available": 97_500,
                "currency": "USD",
            },
            "error": None,
        },
        "get_positions": {
            "schema_version": 1,
            "status": "ok",
            "data": [
                {
                    "symbol": "LME:F:NI:3M",
                    "direction": "BUY",
                    "volume": 2,
                    "yesterday_volume": 1,
                }
            ],
            "error": None,
        },
    }
    gateway._send_command = MagicMock(
        side_effect=lambda action, _payload=None: responses[action]
    )

    gateway.query_account()
    gateway.query_position()

    account = engine.put_account.call_args.args[0]
    position = engine.put_position.call_args.args[0]
    assert isinstance(account, AccountData)
    assert account.account_id == "TAP-ACCOUNT"
    assert isinstance(position, PositionData)
    assert position.direction is Direction.BUY
    assert position.is_query_snapshot is True
    engine.put_account_sync_done.assert_called_once_with("TAP")
    engine.put_position_query_sync_done.assert_called_once_with("TAP", "")


def test_account_and_strategy_topics_are_deduplicated():
    gateway, engine = make_gateway()
    payload = {
        "client_id": "engine-01",
        "strategy_id": "nickel",
        "client_order_id": "nickel-1",
        "symbol": "LME:F:NI:3M",
        "exchange": "LME",
        "direction": "BUY",
        "price": 15_000,
        "volume": 1,
        "traded": 0,
        "status": "SUBMITTED",
    }

    gateway._process_event("orders.TAP-ACCOUNT", "order", payload)
    gateway._process_event("orders.TAP-ACCOUNT.nickel", "order", payload)

    engine.put_order.assert_called_once()
    order = engine.put_order.call_args.args[0]
    assert order.client_id == "engine-01"
    assert order.strategy_id == "nickel"
    assert order.client_order_id == "nickel-1"


def test_td_disconnected_halts_and_td_ready_does_not_resume():
    gateway, engine = make_gateway()
    gateway.connected = True

    gateway._process_event(
        "status.TAP",
        "status",
        {
            "status": "TD_DISCONNECTED",
            "reason": 8193,
            "ready": False,
        },
    )

    engine.halt_trader_session.assert_called_once()
    assert "TD_DISCONNECTED" in engine.halt_trader_session.call_args.args[1]
    assert "8193" in engine.halt_trader_session.call_args.args[1]
    assert gateway.connected is False
    assert gateway._trader_session_halted is True
    assert gateway.stop_event.is_set()

    gateway._process_event(
        "status.TAP",
        "status",
        {"status": "TD_READY", "ready": True},
    )

    engine.halt_trader_session.assert_called_once()
    assert gateway.connected is False
    assert gateway._trader_session_halted is True


def test_tap_ready_false_without_trader_status_does_not_hard_stop():
    gateway, engine = make_gateway()
    gateway.connected = True

    gateway._process_event("status.TAP", "status", {"ready": False})

    engine.halt_trader_session.assert_not_called()
    assert gateway.connected is False
    assert gateway._trader_session_halted is False
    assert gateway.stop_event.is_set() is False
