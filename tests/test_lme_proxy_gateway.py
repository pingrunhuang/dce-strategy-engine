from unittest.mock import MagicMock

import pytest

from src.gateways.lme import LmeGateway
from src.models import TickData


def make_gateway():
    engine = MagicMock()
    engine.logger = MagicMock()
    gateway = LmeGateway(engine)
    gateway._apply_config(
        {
            "ZMQ_HOST": "116.239.24.112",
            "ZMQ_PUB_PORT": 25586,
            "ZMQ_REP_PORT": 25585,
            "ClientID": "engine-01",
            "StrategyID": "nickel",
            "Symbols": ["lme:f:ni:3m"],
        }
    )
    return gateway, engine


def test_config_uses_proxy_endpoints_and_canonical_symbols():
    gateway, _ = make_gateway()

    assert gateway.host == "116.239.24.112"
    assert gateway.pub_port == 25586
    assert gateway.rep_port == 25585
    assert gateway.symbols == ["LME:F:NI:3M"]
    assert gateway.client_td_enabled is False
    assert gateway.td_enabled is False
    assert gateway.md_enabled is True


def test_numeric_instrument_ids_are_accepted():
    gateway, _ = make_gateway()

    gateway._apply_config({"Symbols": ["122864", " 122864 "]})

    assert gateway.symbols == ["122864"]


def test_invalid_symbol_is_rejected():
    gateway, _ = make_gateway()

    with pytest.raises(ValueError, match="ExchangeNo:CommodityType"):
        gateway._apply_config({"Symbols": ["NI3M"]})


def test_client_md_disabled_drops_broadcast_market_data():
    gateway, engine = make_gateway()
    gateway._apply_config({"EnableMD": False, "EnableTD": False})

    gateway._process_event(
        "marketdata.LME.LME:F:NI:3M",
        "marketdata",
        {
            "symbol": "LME:F:NI:3M",
            "kind": "book",
            "bid_price_1": 15_000,
            "ask_price_1": 15_005,
        },
    )

    engine.put_tick.assert_not_called()


def test_book_event_is_converted_to_engine_tick():
    gateway, engine = make_gateway()

    gateway._process_event(
        "marketdata.LME.LME:F:NI:3M",
        "marketdata",
        {
            "symbol": "LME:F:NI:3M",
            "exchange": "LME",
            "kind": "book",
            "last_price": None,
            "volume": None,
            "bid_price_1": 14_995,
            "bid_volume_1": 1,
            "ask_price_1": 15_005,
            "ask_volume_1": 2,
            "exchange_time": "2026-11-25 10:30:01.123",
            "exchange_timestamp": 1_795_593_001_123,
            "local_time": 1_795_593_001_200,
        },
    )

    tick = engine.put_tick.call_args.args[0]
    assert isinstance(tick, TickData)
    assert tick.symbol == "LME:F:NI:3M"
    assert tick.gateway_symbol == "LME:F:NI:3M"
    assert tick.last_price == 0.0
    assert tick.volume == 0
    assert tick.bid_price_1 == 14_995
    assert tick.ask_volume_1 == 2
    assert tick.update_time == "18:30:01"
    assert tick.int_time == 183001123
    assert tick.gateway_name == "LME"


@pytest.mark.parametrize(
    ("exchange_time", "expected_date", "expected_time", "expected_int_time"),
    [
        (
            "2026-12-01 05:42:00.000",
            "2026-12-01",
            "13:42:00",
            134200000,
        ),
        (
            "2026-12-01 16:30:00.456",
            "2026-12-02",
            "00:30:00",
            3000456,
        ),
    ],
)
def test_exchange_time_is_converted_from_utc_to_beijing(
    exchange_time,
    expected_date,
    expected_time,
    expected_int_time,
):
    gateway, _engine = make_gateway()
    exchange_timestamp = 1_796_121_000_456
    local_time = 1_796_121_000_500

    tick = gateway._tick(
        {
            "symbol": "LME:F:NI:3M",
            "exchange_time": exchange_time,
            "exchange_timestamp": exchange_timestamp,
            "local_time": local_time,
        }
    )

    beijing_time = gateway._beijing_datetime(exchange_time)
    assert beijing_time is not None
    assert beijing_time.strftime("%Y-%m-%d") == expected_date
    assert tick.update_time == expected_time
    assert tick.int_time == expected_int_time
    assert tick.update_millisec == exchange_timestamp
    assert tick.local_time == local_time


def test_public_trade_event_is_converted_to_engine_tick():
    gateway, engine = make_gateway()

    gateway._process_event(
        "marketdata.LME.LME:F:NI:3M",
        "marketdata",
        {
            "symbol": "LME:F:NI:3M",
            "kind": "trade",
            "last_price": 15_001,
            "volume": 3,
        },
    )

    tick = engine.put_tick.call_args.args[0]
    assert tick.last_price == 15_001
    assert tick.volume == 3


def test_trading_status_market_data_is_ignored():
    gateway, engine = make_gateway()

    gateway._process_event(
        "marketdata.LME.LME:F:NI:3M",
        "marketdata",
        {"symbol": "LME:F:NI:3M", "kind": "trading_status"},
    )

    engine.put_tick.assert_not_called()


def test_unsubscribed_symbol_is_ignored():
    gateway, engine = make_gateway()

    gateway._process_event(
        "marketdata.LME.LME:F:CU:3M",
        "marketdata",
        {
            "symbol": "LME:F:CU:3M",
            "kind": "book",
            "bid_price_1": 10_000,
            "ask_price_1": 10_001,
        },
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
                "ready": False,
                "transport_ready": True,
                "md_enabled": False,
                "td_enabled": False,
            }
        ),
    )

    assert gateway.ping() is True
    assert gateway.md_enabled is False
    assert gateway.td_enabled is False
    assert gateway.feed_ready is False
    send.reset_mock()
    with pytest.raises(RuntimeError, match="md_enabled=false"):
        gateway._subscribe_symbols()
    send.assert_not_called()


def test_ping_fails_when_transport_is_not_ready(monkeypatch):
    gateway, _engine = make_gateway()
    monkeypatch.setattr(gateway, "_send_command", MagicMock(return_value={"status": "ok"}))
    monkeypatch.setattr(
        gateway,
        "_command_data",
        MagicMock(
            return_value={
                "ready": False,
                "transport_ready": False,
                "md_enabled": True,
                "td_enabled": False,
            }
        ),
    )

    assert gateway.ping() is False


def test_subscribe_uses_client_identity(monkeypatch):
    gateway, _engine = make_gateway()
    send = MagicMock(
        return_value={"schema_version": 1, "status": "ok", "data": {}, "error": None}
    )
    monkeypatch.setattr(gateway, "_send_command", send)

    gateway._subscribe_symbols()

    action, payload = send.call_args.args
    assert action == "subscribe_market_data"
    assert payload["client_id"] == "engine-01"
    assert payload["strategy_id"] == "nickel"
    assert payload["symbols"] == ["LME:F:NI:3M"]


def test_close_unsubscribes_market_data(monkeypatch):
    gateway, _engine = make_gateway()
    gateway.command_socket = object()
    send = MagicMock(
        return_value={"schema_version": 1, "status": "ok", "data": {}, "error": None}
    )
    monkeypatch.setattr(gateway, "_send_command", send)
    monkeypatch.setattr(gateway, "_close_transport", MagicMock())

    gateway.close()

    action, payload = send.call_args.args
    assert action == "unsubscribe_market_data"
    assert payload["symbols"] == ["LME:F:NI:3M"]
    assert gateway.connected is False


def test_status_updates_feed_ready_without_halting():
    gateway, engine = make_gateway()
    gateway.connected = True

    gateway._process_event(
        "status.LME",
        "status",
        {
            "ready": False,
            "md_ready": False,
            "td_ready": False,
            "reason": "LME 614 trade replay cycle complete",
        },
    )
    assert gateway.feed_ready is False
    assert gateway.connected is True
    assert not hasattr(engine, "halt_trader_session") or engine.halt_trader_session.call_count == 0

    gateway._process_event(
        "status.LME",
        "status",
        {
            "ready": True,
            "md_ready": True,
            "td_ready": False,
            "status": "FEED_SYNCHRONIZED",
            "reason": "LME Core L2 refresh synchronized",
        },
    )
    assert gateway.feed_ready is True
    assert gateway.connected is True
    engine.put_tick.assert_not_called()


def test_trading_methods_are_rejected_locally():
    gateway, _engine = make_gateway()

    with pytest.raises(RuntimeError, match="td_enabled=false"):
        gateway.send_order("LME:F:NI:3M", 15_000, 1)
    with pytest.raises(RuntimeError, match="td_enabled=false"):
        gateway.cancel_order(MagicMock())
    with pytest.raises(RuntimeError, match="td_enabled=false"):
        gateway.query_account()
    with pytest.raises(RuntimeError, match="td_enabled=false"):
        gateway.query_position()
    with pytest.raises(RuntimeError, match="td_enabled=false"):
        gateway.query_order()
