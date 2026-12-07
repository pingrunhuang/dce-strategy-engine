import json
import sqlite3
from dataclasses import replace

import pytest

from src.errors import MissingTradeEventIdError, TradeEventConflictError
from src.models import Direction, Offset, TradeData
from src.strategies.base_strategy import BaseStrategy
from tests.route_config import same_gateway_routes


class SqliteStrategy(BaseStrategy):
    def on_tick(self, tick):
        return


class FailingTradeStrategy(SqliteStrategy):
    def on_trade(self, trade):
        super().on_trade(trade)
        raise RuntimeError("strategy callback failed")


def write_initial_positions(tmp_path, strategy_name="SqliteStrategy", volume=1):
    output_dir = tmp_path / "output" / strategy_name
    output_dir.mkdir(parents=True, exist_ok=True)
    path = output_dir / "positions.json"
    path.write_text(
        json.dumps(
            {
                "AAPL": {
                    "long": {"volume": volume, "yesterday_volume": 0},
                    "short": {"volume": 0, "yesterday_volume": 0},
                }
            }
        ),
        encoding="utf-8",
    )
    return path


def make_strategy(strategy_class=SqliteStrategy, name="SqliteStrategy"):
    return strategy_class(
        object(),
        name,
        {"symbols": json.dumps(same_gateway_routes({"IB_PROXY": ["AAPL"]}))},
    )


def make_trade(
    event_id="ib:event-1",
    price=100.0,
    strategy_id="SqliteStrategy",
    trade_cursor=0,
):
    return TradeData(
        symbol="AAPL",
        exchange="SMART",
        trade_id="exec-1",
        order_id="order-1",
        direction=Direction.BUY,
        offset=Offset.OPEN,
        price=price,
        volume=2,
        trade_time="2026-08-14T10:00:00Z",
        gateway_name="IB_PROXY",
        event_id=event_id,
        account_id="DU123",
        client_id="engine-01",
        strategy_id=strategy_id,
        trading_day="20260814",
        trade_cursor=trade_cursor,
    )


def test_first_load_uses_json_and_sqlite_contains_no_positions(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    write_initial_positions(tmp_path)
    strategy = make_strategy()

    strategy.load_positions()

    db_path = tmp_path / "output" / "SqliteStrategy" / "engine_state.sqlite3"
    assert db_path.exists()
    with sqlite3.connect(db_path) as connection:
        assert connection.execute(
            "SELECT name FROM sqlite_master WHERE name = 'strategy_positions'"
        ).fetchone() is None
        assert connection.execute(
            "SELECT name FROM sqlite_master WHERE name = 'gateway_trade_cursors'"
        ).fetchone() == ("gateway_trade_cursors",)
    assert strategy.pos_long("AAPL") == 1


def test_positions_json_is_authoritative_on_every_restart(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    write_initial_positions(tmp_path, volume=3)
    first = make_strategy()
    first.load_positions()
    first.set_trade_cursor("IB_PROXY", 12)
    write_initial_positions(tmp_path, volume=7)

    restarted = make_strategy()
    restarted.load_positions()

    assert restarted.pos_long("AAPL") == 7
    assert restarted.pos_short("AAPL") == 0
    assert restarted.get_trade_cursor("IB_PROXY") == 12


def test_old_sqlite_schema_version_fails_without_migration(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    write_initial_positions(tmp_path)
    strategy = make_strategy()
    strategy.load_positions()
    with sqlite3.connect(strategy.engine_state_file_path()) as connection:
        connection.execute(
            "UPDATE engine_metadata SET value = '1' WHERE key = 'schema_version'"
        )

    restarted = make_strategy()
    with pytest.raises(RuntimeError, match="Recreate .*engine_state.sqlite3"):
        restarted.load_positions()


def test_opposite_open_trade_updates_memory_and_save_exports_net_position(
    tmp_path, monkeypatch
):
    monkeypatch.chdir(tmp_path)
    write_initial_positions(tmp_path, volume=13)
    strategy = make_strategy()
    strategy.load_positions()
    trade = replace(
        make_trade(event_id="ib:sell-open"),
        direction=Direction.SELL,
        offset=Offset.OPEN,
        volume=10,
    )

    assert strategy.process_trade(trade) is True

    assert strategy.pos_long("AAPL") == 3
    assert strategy.pos_short("AAPL") == 0
    strategy.save_positions()
    saved = json.loads(
        (tmp_path / "output" / "SqliteStrategy" / "positions.json").read_text()
    )
    assert saved["AAPL"]["long"]["volume"] == 3
    with sqlite3.connect(strategy.engine_state_file_path()) as connection:
        assert connection.execute(
            "SELECT name FROM sqlite_master WHERE name = 'strategy_positions'"
        ).fetchone() is None


def test_operator_edited_json_overrides_previous_runtime_position_on_restart(
    tmp_path, monkeypatch
):
    monkeypatch.chdir(tmp_path)
    json_path = write_initial_positions(tmp_path)
    first = make_strategy()
    first.load_positions()
    trade = make_trade()

    assert first.process_trade(trade) is True
    assert first.pos_long("AAPL") == 3

    json_path.write_text(
        json.dumps(
            {
                "AAPL": {
                    "long": {"volume": 99, "yesterday_volume": 0},
                    "short": {"volume": 0, "yesterday_volume": 0},
                }
            }
        ),
        encoding="utf-8",
    )
    restarted = make_strategy()
    restarted.load_positions()

    assert restarted.pos_long("AAPL") == 99
    assert restarted.processed_trade_event_ids == set()
    assert restarted.duplicate_trade_event_counts == {}


def test_duplicate_trade_is_ignored_only_within_current_session(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    write_initial_positions(tmp_path)
    strategy = make_strategy()
    strategy.load_positions()
    trade = make_trade()

    assert strategy.process_trade(trade) is True
    assert strategy.process_trade(trade) is False

    assert strategy.pos_long("AAPL") == 3
    assert strategy.processed_trade_event_ids == {trade.event_id}
    assert strategy.duplicate_trade_event_counts == {trade.event_id: 1}


def test_strategy_start_clears_temporary_trade_cache(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    write_initial_positions(tmp_path)
    strategy = make_strategy()
    strategy.load_positions()
    trade = make_trade()
    strategy.process_trade(trade)
    strategy.process_trade(trade)

    strategy.on_start()

    assert strategy.processed_trade_event_ids == set()
    assert strategy.trade_event_payload_hashes == {}
    assert strategy.duplicate_trade_event_counts == {}
    assert strategy.trade_apply_counts == {}


def test_missing_event_id_is_rejected_without_changing_state(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    write_initial_positions(tmp_path)
    strategy = make_strategy()
    strategy.load_positions()

    with pytest.raises(MissingTradeEventIdError):
        strategy.process_trade(replace(make_trade(), event_id=""))

    assert strategy.pos_long("AAPL") == 1
    assert strategy.processed_trade_event_ids == set()


def test_wrong_strategy_owner_is_rejected_before_sqlite_write(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    write_initial_positions(tmp_path)
    strategy = make_strategy()
    strategy.load_positions()

    with pytest.raises(ValueError, match="refused trade owned by"):
        strategy.process_trade(make_trade(strategy_id="AnotherStrategy"))

    assert strategy.pos_long("AAPL") == 1
    assert strategy.processed_trade_event_ids == set()


def test_reused_event_id_with_different_payload_is_a_hard_error(
    tmp_path, monkeypatch
):
    monkeypatch.chdir(tmp_path)
    write_initial_positions(tmp_path)
    strategy = make_strategy()
    strategy.load_positions()
    strategy.process_trade(make_trade())

    with pytest.raises(TradeEventConflictError):
        strategy.process_trade(make_trade(price=101.0))

    assert strategy.pos_long("AAPL") == 3
    assert strategy.duplicate_trade_event_counts == {"ib:event-1": 0}


def test_strategy_callback_failure_rolls_back_event_and_positions(
    tmp_path, monkeypatch
):
    monkeypatch.chdir(tmp_path)
    write_initial_positions(tmp_path, strategy_name="FailingTradeStrategy")
    strategy = make_strategy(FailingTradeStrategy, "FailingTradeStrategy")
    strategy.load_positions()

    with pytest.raises(RuntimeError, match="strategy callback failed"):
        strategy.process_trade(make_trade(strategy_id="FailingTradeStrategy"))

    assert strategy.pos_long("AAPL") == 1
    assert strategy.processed_trade_event_ids == set()


def test_operator_position_and_trade_cursor_prevent_restart_replay(
    tmp_path, monkeypatch
):
    monkeypatch.chdir(tmp_path)
    write_initial_positions(tmp_path)
    first = make_strategy()
    first.load_positions()
    first.set_trade_cursor("IB_PROXY", 40)
    trade = make_trade(trade_cursor=41)

    assert first.process_trade(trade) is True
    assert first.pos_long("AAPL") == 3
    assert first.get_trade_cursor("IB_PROXY") == 41

    write_initial_positions(tmp_path, volume=3)

    restarted = make_strategy()
    restarted.load_positions()
    assert restarted.process_trade(trade) is False
    assert restarted.pos_long("AAPL") == 3
    assert restarted.get_trade_cursor("IB_PROXY") == 41


def test_failed_trade_does_not_advance_trade_cursor(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    write_initial_positions(tmp_path, strategy_name="FailingTradeStrategy")
    strategy = make_strategy(FailingTradeStrategy, "FailingTradeStrategy")
    strategy.load_positions()
    strategy.set_trade_cursor("IB_PROXY", 9)

    with pytest.raises(RuntimeError, match="strategy callback failed"):
        strategy.process_trade(
            make_trade(
                event_id="ib:failed-cursor",
                strategy_id="FailingTradeStrategy",
                trade_cursor=10,
            )
        )

    assert strategy.get_trade_cursor("IB_PROXY") == 9
    assert strategy.pos_long("AAPL") == 1
