import json
from unittest.mock import MagicMock

from src.strategies.impl.Arb_GC_ib_test import IBPROXYStrategy
from tests.route_config import same_gateway_routes


def test_strategy_uses_configured_ib_proxy_legs():
    symbols = [
        "FUT:GC:202608:COMEX:100:GC",
        "FUT:GC:202610:COMEX:100:GC",
    ]
    engine = MagicMock()
    strategy = IBPROXYStrategy(
        engine,
        "IBPROXYStrategy",
        {"symbols": json.dumps(same_gateway_routes({"IB_PROXY": symbols}))},
    )

    strategy.on_init()

    assert strategy.context.symbol_R1 == symbols[0]
    assert strategy.context.symbol_R2 == symbols[1]
    assert strategy.get_gateway(symbols[0]) == "IB_PROXY"
    assert strategy.get_gateway(symbols[1]) == "IB_PROXY"
    assert strategy.gateways() == ["IB_PROXY"]
