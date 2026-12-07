from unittest.mock import MagicMock, patch

import pytest

from src.engine import TradingEngine
from src.gateways.ctp import CtpGateway
from src.trader_session import mark_session_ready
from src.models import (
    AccountData,
    Direction,
    Offset,
    OrderData,
    OrderQueryStatus,
    OrderStatus,
    PositionData,
    Status,
    TickData,
    TradeData,
)


def make_gateway(**overrides):
    engine = MagicMock()
    engine.logger = MagicMock()
    config = {
        "ZMQ_HOST": "ctp-proxy",
        "ZMQ_PUB_PORT": 5565,
        "ZMQ_REP_PORT": 5566,
        "ClientID": "engine-01",
        "StrategyID": "arb-au",
        "Symbols": ["au2608", "au2608", "sc2609"],
    }
    config.update(overrides)
    gateway = CtpGateway(
        engine,
        config,
    )
    return gateway, engine


def ok(data):
    return {
        "schema_version": 1,
        "status": "ok",
        "request_id": "test",
        "data": data,
        "error": None,
    }


def test_config_uses_static_identity_and_preserves_ctp_symbols():
    gateway, _ = make_gateway()

    assert gateway.host == "ctp-proxy"
    assert gateway.pub_port == 5565
    assert gateway.rep_port == 5566
    assert gateway.client_id == "engine-01"
    assert gateway.strategy_id == "arb-au"
    assert gateway.symbols == ["au2608", "sc2609"]


def test_proxy_readiness_requires_native_session_and_database():
    gateway, _ = make_gateway()
    gateway._send_command = MagicMock(
        return_value=ok({"ready": True, "database_ready": True})
    )

    assert gateway._require_proxy_ready()["ready"] is True

    gateway._send_command.return_value = ok(
        {"ready": True, "database_ready": False}
    )
    try:
        gateway._require_proxy_ready()
    except RuntimeError as exc:
        assert "database" in str(exc)
    else:
        raise AssertionError("database_ready=false should reject the connection")


def test_proxy_readiness_records_md_and_td_capabilities():
    gateway, _ = make_gateway()
    gateway._send_command = MagicMock(
        return_value=ok(
            {
                "ready": True,
                "database_ready": True,
                "md_enabled": True,
                "td_enabled": False,
            }
        )
    )

    gateway._require_proxy_ready()

    assert gateway.md_enabled is True
    assert gateway.td_enabled is False


def test_client_capability_intersects_with_proxy_capability():
    gateway, _ = make_gateway(EnableMD=True, EnableTD=False)
    gateway._send_command = MagicMock(
        return_value=ok(
            {
                "ready": True,
                "database_ready": True,
                "md_enabled": True,
                "td_enabled": True,
            }
        )
    )

    gateway._require_proxy_ready()

    assert gateway.proxy_md_enabled is True
    assert gateway.proxy_td_enabled is True
    assert gateway.client_md_enabled is True
    assert gateway.client_td_enabled is False
    assert gateway.md_enabled is True
    assert gateway.td_enabled is False
    gateway._send_command.reset_mock()
    with pytest.raises(RuntimeError, match="td_enabled=false"):
        gateway.query_account()
    gateway._send_command.assert_not_called()


def test_td_disabled_gateway_rejects_account_query_locally():
    gateway, _ = make_gateway()
    gateway.td_enabled = False
    gateway._send_command = MagicMock()

    with pytest.raises(RuntimeError, match="td_enabled=false"):
        gateway.query_account()

    gateway._send_command.assert_not_called()


def test_md_disabled_gateway_rejects_configured_subscriptions_locally():
    gateway, _ = make_gateway()
    gateway.md_enabled = False
    gateway._send_command = MagicMock()

    with pytest.raises(RuntimeError, match="md_enabled=false"):
        gateway._subscribe_symbols()

    gateway._send_command.assert_not_called()


def test_client_md_disabled_drops_broadcast_market_data():
    gateway, engine = make_gateway(EnableMD=False)

    gateway._process_event(
        "marketdata.CTP.au2608",
        "marketdata",
        {"symbol": "au2608", "last_price": 780.0},
    )

    engine.put_tick.assert_not_called()


def test_market_data_event_is_converted_to_engine_tick():
    gateway, engine = make_gateway()

    gateway._process_event(
        "marketdata.CTP.au2608",
        "marketdata",
        {
            "symbol": "au2608",
            "exchange": "SHFE",
            "last_price": 780.2,
            "volume": 10,
            "open_interest": 100,
            "upper_limit": 850,
            "lower_limit": 700,
            "bid_price_1": 780.0,
            "bid_volume_1": 1,
            "ask_price_1": 780.2,
            "ask_volume_1": 2,
            "update_time": "10:30:01",
            "update_millisec": 1_785_291_401_123,
            "int_time": 103001123,
            "local_time": 1_785_291_401_200,
        },
    )

    tick = engine.put_tick.call_args.args[0]
    assert isinstance(tick, TickData)
    assert tick.symbol == "au2608"
    assert tick.exchange == "SHFE"
    assert tick.int_time == 103001123
    assert tick.gateway_name == "CTP"


def test_positions_event_maps_long_short_and_ignores_net():
    gateway, engine = make_gateway()

    gateway._process_event(
        "positions.123456",
        "positions",
        [
            {
                "symbol": "au2608",
                "direction": "LONG",
                "volume": 2,
                "yesterday_volume": 1,
            },
            {
                "symbol": "sc2609",
                "direction": "SHORT",
                "volume": 3,
                "yesterday_volume": 0,
            },
            {
                "symbol": "net2609",
                "direction": "NET",
                "volume": 1,
                "yesterday_volume": 0,
            },
        ],
    )

    positions = [call.args[0] for call in engine.put_position.call_args_list]
    assert [position.direction for position in positions] == [
        Direction.BUY,
        Direction.SELL,
    ]
    assert all(isinstance(position, PositionData) for position in positions)
    engine.logger.warning.assert_called_once()


def test_trade_event_maps_stable_identity_metadata():
    gateway, engine = make_gateway()
    payload = {
        "symbol": "au2608",
        "exchange": "SHFE",
        "trade_id": "trade-1",
        "client_order_id": "arb-au-1",
        "direction": "BUY",
        "offset": "OPEN",
        "price": 780.0,
        "volume": 1,
        "trade_time": "10:30:01",
        "event_id": "ctp:event-1",
        "account_id": "123456",
        "client_id": "engine-01",
        "strategy_id": "arb-au",
        "trading_day": "20260814",
        "trade_cursor": 17,
    }

    gateway._process_event("trades.123456", "trade", payload)

    trade = engine.put_trade.call_args.args[0]
    assert isinstance(trade, TradeData)
    assert trade.event_id == "ctp:event-1"
    assert trade.account_id == "123456"
    assert trade.client_id == "engine-01"
    assert trade.strategy_id == "arb-au"
    assert trade.trading_day == "20260814"
    assert trade.trade_cursor == 17


def test_unowned_trade_logging_distinguishes_foreign_and_invalid_identity():
    gateway, engine = make_gateway()
    foreign = {
        "client_id": "another-engine",
        "strategy_id": "SomeStrategy",
        "event_id": "ctp:foreign",
    }

    gateway._process_event("trades.123456", "trade", foreign)

    engine.put_trade.assert_not_called()
    gateway.logger.debug.assert_called_once()
    gateway.logger.error.assert_not_called()

    gateway.logger.reset_mock()
    invalid = {
        "client_id": "engine-01",
        "strategy_id": "",
        "event_id": "ctp:invalid",
    }
    gateway._process_event("trades.123456", "trade", invalid)

    gateway.logger.error.assert_called_once()
    gateway.logger.debug.assert_not_called()


def test_send_and_cancel_order_use_static_proxy_identity():
    gateway, _ = make_gateway()
    gateway.connected = True
    gateway._send_command = MagicMock(
        return_value=ok(
            {
                "accepted": True,
                "duplicate": False,
                "client_order_id": "arb-au-fixed",
                "order_ref": "123",
            }
        )
    )

    with patch("src.gateways.ctp.uuid.uuid4") as uuid4:
        uuid4.return_value.hex = "fixed"
        order_id = gateway.send_order(
            "au2608",
            780.0,
            1,
            Direction.BUY,
            Offset.OPEN,
            strategy_id="ArbStrategyAu",
        )

    assert order_id == "arb-au-fixed"
    action, payload = gateway._send_command.call_args.args
    assert action == "place_order"
    assert payload["client_id"] == "engine-01"
    assert payload["strategy_id"] == "ArbStrategyAu"
    assert payload["client_order_id"] == "ArbStrategyAu-fixed"
    assert payload["symbol"] == "au2608"

    gateway._send_command.reset_mock()
    gateway._send_command.return_value = ok({"accepted": True})
    gateway.cancel_order(
        OrderData(
            symbol="au2608",
            exchange="SHFE",
            order_id=order_id,
            direction=Direction.BUY,
            offset=Offset.OPEN,
            price=780.0,
            volume=1,
            traded=0,
            status=OrderStatus(Status.SUBMITTED),
            order_ref="123",
            gateway_name="CTP",
            strategy_id="ArbStrategyAu",
        ),
        strategy_id="ArbStrategyAu",
    )
    action, payload = gateway._send_command.call_args.args
    assert action == "cancel_order"
    assert payload == {
        "client_id": "engine-01",
        "strategy_id": "ArbStrategyAu",
        "client_order_id": "arb-au-fixed",
    }


def test_cancel_order_logs_terminal_idempotent_response():
    gateway, _ = make_gateway()
    gateway._client_order_ids.add("order-1")
    gateway._send_command = MagicMock(
        return_value=ok(
            {
                "accepted": True,
                "submitted": False,
                "duplicate": True,
                "already_terminal": True,
                "client_order_id": "order-1",
                "status": "CANCELLED",
            }
        )
    )
    order = OrderData(
        symbol="ag2612",
        exchange="SHFE",
        order_id="order-1",
        direction=Direction.BUY,
        offset=Offset.OPEN,
        price=8000.0,
        volume=1,
        traded=0,
        status=OrderStatus(Status.SUBMITTED),
        order_ref="2",
        gateway_name="RH_CN",
    )

    gateway.cancel_order(order, strategy_id="arb-ag")

    gateway.logger.warning.assert_called_once()
    message = gateway.logger.warning.call_args.args[0]
    assert "already terminal" in message
    assert "proxy_status=CANCELLED" in message
    assert "engine_status=SUBMITTED" in message


def test_order_events_use_client_order_id_and_are_deduplicated():
    gateway, engine = make_gateway()
    payload = {
        "client_id": "engine-01",
        "strategy_id": "arb-au",
        "client_order_id": "arb-au-1",
        "symbol": "au2608",
        "exchange": "SHFE",
        "order_id": "123456",
        "order_ref": "42",
        "front_id": 1,
        "session_id": 2,
        "direction": "BUY",
        "offset": "OPEN",
        "price": 780.0,
        "volume": 1,
        "traded": 0,
        "status": "SUBMITTED",
    }

    gateway._process_event("orders.123456", "order", payload)
    gateway._process_event("orders.123456.arb-au", "order", payload)

    engine.put_order.assert_called_once()
    order = engine.put_order.call_args.args[0]
    assert order.order_id == "arb-au-1"
    assert order.order_ref == "42"
    assert order.front_id == 1
    assert order.session_id == 2
    assert order.client_id == "engine-01"
    assert order.strategy_id == "arb-au"
    assert order.client_order_id == "arb-au-1"
    assert order.broker_order_id == "123456"


def test_snapshot_queries_emit_models_and_sync_signals():
    gateway, engine = make_gateway()
    responses = {
        "get_account": ok(
            {
                "account_id": "123456",
                "balance": 100_000,
                "frozen": 2_500,
                "available": 97_500,
                "currency": "CNY",
            }
        ),
        "get_positions": ok(
            [
                {
                    "symbol": "au2608",
                    "direction": "LONG",
                    "volume": 2,
                    "yesterday_volume": 1,
                }
            ]
        ),
    }
    gateway._send_command = MagicMock(
        side_effect=lambda action, _payload=None: responses[action]
    )

    gateway.query_account()
    gateway.query_position()

    account = engine.put_account.call_args.args[0]
    position = engine.put_position.call_args.args[0]
    assert isinstance(account, AccountData)
    assert account.account_id == "123456"
    assert isinstance(position, PositionData)
    assert position.direction is Direction.BUY
    assert position.is_query_snapshot is True
    engine.put_account_sync_done.assert_called_once_with("CTP")
    engine.put_position_query_sync_done.assert_called_once_with("CTP", "")
    gateway._send_command.assert_any_call("get_account", {"force_refresh": True})
    gateway._send_command.assert_any_call("get_positions", {"force_refresh": True})


def test_cached_snapshot_queries_omit_force_refresh():
    gateway, _engine = make_gateway()
    responses = {
        "get_account": ok(
            {
                "account_id": "123456",
                "balance": 100_000,
                "frozen": 0,
                "available": 100_000,
                "currency": "CNY",
            }
        ),
        "get_positions": ok([]),
    }
    gateway._send_command = MagicMock(
        side_effect=lambda action, _payload=None: responses[action]
    )

    gateway.query_account(force_refresh=False, max_age_ms=60_000)
    gateway.query_position(force_refresh=False, max_age_ms=60_000)

    gateway._send_command.assert_any_call("get_account", {"max_age_ms": 60_000})
    gateway._send_command.assert_any_call("get_positions", {"max_age_ms": 60_000})


def test_order_query_filters_pending_status():
    gateway, engine = make_gateway()
    base = {
        "client_id": "engine-01",
        "strategy_id": "arb-au",
        "symbol": "au2608",
        "exchange": "SHFE",
        "direction": "BUY",
        "offset": "OPEN",
        "price": 780.0,
        "volume": 1,
        "traded": 0,
    }
    gateway._send_command = MagicMock(
        return_value=ok(
            [
                {
                    **base,
                    "client_order_id": "pending",
                    "order_ref": "1",
                    "status": "SUBMITTED",
                },
                {
                    **base,
                    "client_order_id": "done",
                    "order_ref": "2",
                    "status": "TRADED",
                },
            ]
        )
    )

    gateway.query_order(status=OrderQueryStatus.PENDING)

    orders = [call.args[0] for call in engine.put_order.call_args_list]
    assert [order.order_id for order in orders] == ["pending"]


@pytest.mark.parametrize(
    "status",
    [
        "TD_DISCONNECTED",
        "td_disconnected",
        "TD_AUTH_FAILED",
        "TD_LOGIN_FAILED",
        "SETTLEMENT_CONFIRM_FAILED",
    ],
)
def test_trader_session_not_ready_status_requests_engine_halt(status):
    gateway, engine = make_gateway()
    gateway.connected = True

    gateway._process_event(
        "status.CTP",
        "status",
        {"status": status, "reason": 8193},
    )

    assert gateway.connected is False
    assert gateway._trader_session_halted is True
    assert gateway.stop_event.is_set()
    engine.halt_trader_session.assert_called_once()
    gateway_name, reason = engine.halt_trader_session.call_args.args
    assert gateway_name == "CTP"
    assert status.upper() in reason
    assert "reason=8193" in reason


def test_market_data_disconnect_does_not_halt_engine():
    gateway, engine = make_gateway()
    gateway.connected = True

    gateway._process_event(
        "status.CTP",
        "status",
        {"status": "MD_DISCONNECTED"},
    )

    engine.halt_trader_session.assert_not_called()
    assert gateway.connected is False
    assert gateway._trader_session_halted is False
    assert gateway.stop_event.is_set() is False


def test_td_disconnected_hard_stops_and_ignores_later_ready():
    engine = TradingEngine(strategies_dir="tests/mock_strategies")

    class Strategy:
        def __init__(self):
            self.active = True
            self.stopped = 0

        def on_stop(self):
            self.stopped += 1
            self.active = False

        def save_positions(self):
            return None

    strategy = Strategy()
    engine.strategy_manager.strategies["arb"] = strategy
    engine.active = True
    gateway = CtpGateway(
        engine,
        {"ClientID": "engine-01", "StrategyID": "arb"},
    )
    gateway.connected = True
    engine.add_gateway("CTP", gateway)
    other = MagicMock()
    other.connected = True
    engine.add_gateway("TAP", other)

    gateway._process_event(
        "status.CTP",
        "status",
        {
            "status": "TD_DISCONNECTED",
            "reason": 8193,
            "message": "heartbeat timeout",
        },
    )

    assert engine.halted is True
    assert engine.active is False
    assert engine.exit_code == -1
    assert "TD_DISCONNECTED" in engine.fatal_error
    assert "8193" in engine.fatal_error
    assert "heartbeat timeout" in engine.fatal_error
    assert strategy.active is False
    assert strategy.stopped == 1
    assert gateway.connected is False
    assert gateway.stop_event.is_set()
    assert other.connected is False
    assert other._trader_session_halted is True
    other.stop_event.set.assert_called()

    gateway._process_event("status.CTP", "status", {"status": "TD_READY"})
    gateway._process_event("status.CTP", "status", {"status": "TD_CONNECTED"})

    assert engine.halted is True
    assert engine.active is False
    assert engine.exit_code == -1
    assert gateway.connected is False
    assert strategy.stopped == 1
    assert "8193" in engine.fatal_error

    gateway._send_command = MagicMock()
    assert (
        gateway.send_order("au2608", 500.0, 1, Direction.BUY, Offset.OPEN, "arb")
        == ""
    )
    gateway.cancel_order(
        OrderData(
            symbol="au2608",
            exchange="SHFE",
            order_id="arb-1",
            direction=Direction.BUY,
            offset=Offset.OPEN,
            price=500.0,
            volume=1,
            traded=0,
            status=OrderStatus(Status.SUBMITTED),
            order_ref="1",
            gateway_name="CTP",
            strategy_id="arb",
        ),
        strategy_id="arb",
    )
    gateway._send_command.assert_not_called()
    assert (
        engine.send_order(
            "au2608",
            500.0,
            1,
            Direction.BUY,
            Offset.OPEN,
            "CTP",
            "arb",
        )
        == ""
    )
    engine.cancel_order(
        OrderData(
            symbol="au2608",
            exchange="SHFE",
            order_id="arb-1",
            direction=Direction.BUY,
            offset=Offset.OPEN,
            price=500.0,
            volume=1,
            traded=0,
            status=OrderStatus(Status.SUBMITTED),
            order_ref="1",
            gateway_name="CTP",
        ),
        gateway_name="CTP",
    )
    gateway._send_command.assert_not_called()


def test_reconnect_and_ready_marker_do_not_resume_after_halt():
    gateway, engine = make_gateway()
    gateway._trader_session_halted = True
    gateway.connected = True
    gateway._setup_sockets = MagicMock()

    gateway._reconnect("heartbeat timeout")

    gateway._setup_sockets.assert_not_called()
    assert gateway.connected is False

    engine.halted = True
    gateway._trader_session_halted = False
    gateway.connected = True
    assert mark_session_ready(gateway) is False
    assert gateway.connected is False
