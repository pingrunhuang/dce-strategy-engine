from unittest.mock import MagicMock

import pytest
import zmq

from src.gateways.rh import RhGateway
from src.models import GatewayName, TickData


def make_gateway(
    gateway_name=GatewayName.RH_GLOBAL.value,
    pub_port=5605,
    rep_port=5606,
):
    engine = MagicMock()
    engine.logger = MagicMock()
    gateway = RhGateway(
        engine,
        {
            "ZMQ_HOST": "rh-proxy",
            "ZMQ_PUB_PORT": pub_port,
            "ZMQ_REP_PORT": rep_port,
            "ClientID": "engine-rh",
            "StrategyID": "rh-default",
            "Symbols": ["BRN2610"],
        },
        gateway_name=gateway_name,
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


@pytest.mark.parametrize(
    ("gateway_name", "pub_port", "rep_port"),
    (
        (GatewayName.RH_CN.value, 5595, 5596),
        (GatewayName.RH_GLOBAL.value, 5605, 5606),
    ),
)
def test_rh_gateway_instances_have_independent_identity_and_ports(
    gateway_name,
    pub_port,
    rep_port,
):
    gateway, _engine = make_gateway(gateway_name, pub_port, rep_port)

    assert gateway.gateway_name == gateway_name
    assert gateway.host == "rh-proxy"
    assert gateway.pub_port == pub_port
    assert gateway.rep_port == rep_port


def test_rh_gateway_subscribes_only_rh_identity_topics():
    gateway, _engine = make_gateway()
    sub_socket = MagicMock()
    command_socket = MagicMock()
    context = MagicMock()
    context.socket.side_effect = [sub_socket, command_socket]
    gateway.context = context

    gateway._setup_sockets()

    topics = {
        call.args[1]
        for call in sub_socket.setsockopt_string.call_args_list
        if call.args[0] == zmq.SUBSCRIBE
    }
    assert "marketdata.RH_GLOBAL." in topics
    assert "status.RH_GLOBAL" in topics
    assert "errors.RH_GLOBAL" in topics
    assert "marketdata.RH_CN." not in topics
    assert "marketdata.CTP." not in topics


@pytest.mark.parametrize("reported_gateway", ["CTP", "RH_CN"])
def test_rh_global_gateway_rejects_cross_wired_proxy(reported_gateway):
    gateway, _engine = make_gateway()
    gateway._send_command = MagicMock(
        return_value=ok(
            {
                "ready": True,
                "database_ready": True,
                "gateway_name": reported_gateway,
            }
        )
    )

    with pytest.raises(RuntimeError, match="identity mismatch"):
        gateway._require_proxy_ready()


def test_rh_global_gateway_accepts_matching_proxy_identity():
    gateway, _engine = make_gateway()
    gateway._send_command = MagicMock(
        return_value=ok(
            {
                "ready": True,
                "database_ready": True,
                "gateway_name": "RH_GLOBAL",
            }
        )
    )

    assert gateway._require_proxy_ready()["gateway_name"] == "RH_GLOBAL"


def test_rh_market_data_maps_to_rh_tick():
    gateway, engine = make_gateway()
    gateway._process_event(
        "marketdata.RH_GLOBAL.BRN2610",
        "marketdata",
        {
            "symbol": "BRN2610",
            "exchange": "ICE",
            "last_price": 72.5,
            "volume": 10,
            "open_interest": 20,
        },
    )

    tick = engine.put_tick.call_args.args[0]
    assert isinstance(tick, TickData)
    assert tick.gateway_name == GatewayName.RH_GLOBAL.value
    assert tick.exchange == "ICE"
