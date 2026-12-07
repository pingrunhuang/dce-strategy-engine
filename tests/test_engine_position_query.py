from unittest.mock import MagicMock

from src.engine import TradingEngine


def make_engine():
    engine = TradingEngine(strategies_dir="unused")
    engine.logger = MagicMock()
    engine.strategy_manager = MagicMock()
    return engine


def test_query_completion_notifies_strategies_separately_from_push_sync():
    engine = make_engine()
    engine.all_synced = True

    engine._handle_position_sync_done("IB_PROXY")
    engine.strategy_manager.on_position_sync_done.assert_not_called()

    engine._handle_position_query_sync_done(("IB_PROXY", "sample-1"))
    engine.strategy_manager.on_position_sync_done.assert_called_once_with(
        "IB_PROXY",
        "sample-1",
    )


def test_position_query_does_not_fall_back_to_another_gateway():
    engine = make_engine()
    ctp_gateway = MagicMock()
    engine.gateways = {"CTP": ctp_gateway}

    engine.query_position("au2608", "TAP")

    ctp_gateway.query_position.assert_not_called()
    engine.logger.error.assert_called_once_with(
        "[Engine] 未找到持仓查询接口 TAP"
    )


def test_position_query_forwards_sample_id_to_selected_gateway():
    engine = make_engine()
    tap_gateway = MagicMock()
    engine.gateways = {"TAP": tap_gateway}

    engine.query_position("", "TAP", query_id="sample-1")

    tap_gateway.query_position.assert_called_once_with(
        "",
        query_id="sample-1",
    )
