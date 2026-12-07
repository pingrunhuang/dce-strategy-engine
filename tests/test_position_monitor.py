import json
from datetime import datetime
from unittest.mock import MagicMock

from src.models import Direction, PositionData
from src.strategies.impl.PositionMonitor import BEIJING_TZ, PositionMonitor


def make_monitor(tmp_path, monkeypatch):
    output_dir = tmp_path / "PositionMonitor"
    output_dir.mkdir()
    config_path = output_dir / "config.json"
    config_path.write_text(
        json.dumps({
            "gateways": ["IB_PROXY", "CTP"],
            "interval_seconds": 60,
            "response_timeout_seconds": 0.01,
        }),
        encoding="utf-8",
    )
    monkeypatch.setattr(PositionMonitor, "CONFIG_PATH", str(config_path))
    monkeypatch.setattr(PositionMonitor, "OUTPUT_DIR", str(output_dir))
    monkeypatch.setattr(
        PositionMonitor,
        "LATEST_SUCCESS_PATH",
        str(output_dir / "latest_success.json"),
    )
    monkeypatch.setattr(
        PositionMonitor,
        "STATUS_PATH",
        str(output_dir / "status.json"),
    )
    monkeypatch.setattr(
        PositionMonitor,
        "_beijing_now",
        staticmethod(lambda: datetime(2026, 6, 28, 14, 30, tzinfo=BEIJING_TZ)),
    )
    engine = MagicMock()
    engine.gateways = {"IB_PROXY": MagicMock(), "CTP": MagicMock()}
    monitor = PositionMonitor(engine, "PositionMonitor", {})
    monitor.on_init()
    monitor.active = True
    return monitor, output_dir


def test_position_monitor_updates_latest_only_when_all_gateways_finish(
    tmp_path,
    monkeypatch,
):
    monitor, output_dir = make_monitor(tmp_path, monkeypatch)

    def query_position(_symbol, gateway, query_id="", **_kwargs):
        if gateway == "IB_PROXY":
            monitor.on_position(PositionData(
                symbol="GC2608",
                direction=Direction.BUY,
                volume=2,
                gateway_name=gateway,
                is_query_snapshot=True,
                query_id=query_id,
            ))
            monitor.on_position(PositionData(
                symbol="GC2608",
                direction=Direction.SELL,
                volume=1,
                gateway_name=gateway,
                is_query_snapshot=True,
                query_id=query_id,
            ))
        if gateway == "CTP":
            monitor.on_position(PositionData(
                symbol="au2608",
                direction=Direction.SELL,
                volume=1,
                gateway_name=gateway,
                is_query_snapshot=True,
                query_id=query_id,
            ))
        monitor.on_position_sync_done(gateway, query_id)

    monitor.engine.query_position.side_effect = query_position

    assert monitor._sample() is True

    latest = json.loads(
        (output_dir / "latest_success.json").read_text(encoding="utf-8")
    )
    assert latest["time"] == "2026-06-28T14:30:00+08:00"
    assert latest["timezone"] == "Asia/Shanghai"
    assert latest["gateways"]["IB_PROXY"] == [{
        "symbol": "GC2608",
        "net_pos": 1,
        "long_pos": 2,
        "short_pos": 1,
    }]
    assert latest["gateways"]["CTP"] == [{
        "symbol": "au2608",
        "net_pos": -1,
        "long_pos": 0,
        "short_pos": 1,
    }]

    status = json.loads((output_dir / "status.json").read_text(encoding="utf-8"))
    assert status["last_attempt_complete"] is True
    assert status["failed_gateways"] == []


def test_position_monitor_failed_sample_does_not_overwrite_latest_success(
    tmp_path,
    monkeypatch,
):
    monitor, output_dir = make_monitor(tmp_path, monkeypatch)

    def successful_query(_symbol, gateway, query_id="", **_kwargs):
        monitor.on_position(PositionData(
            symbol=f"{gateway}_OLD",
            direction=Direction.BUY,
            volume=1,
            gateway_name=gateway,
            is_query_snapshot=True,
            query_id=query_id,
        ))
        monitor.on_position_sync_done(gateway, query_id)

    monitor.engine.query_position.side_effect = successful_query
    assert monitor._sample() is True
    old_latest = (output_dir / "latest_success.json").read_text(encoding="utf-8")

    def partial_query(_symbol, gateway, query_id="", **_kwargs):
        if gateway == "IB_PROXY":
            monitor.on_position(PositionData(
                symbol="GC_NEW",
                direction=Direction.BUY,
                volume=9,
                gateway_name=gateway,
                is_query_snapshot=True,
                query_id=query_id,
            ))
            monitor.on_position_sync_done(gateway, query_id)

    monitor.engine.query_position.side_effect = partial_query

    assert monitor._sample() is False
    assert (output_dir / "latest_success.json").read_text(encoding="utf-8") == old_latest

    status = json.loads((output_dir / "status.json").read_text(encoding="utf-8"))
    assert status["last_attempt_complete"] is False
    assert status["succeeded_gateways"] == ["IB_PROXY"]
    assert status["failed_gateways"] == ["CTP"]
    assert status["last_success_time"] == "2026-06-28T14:30:00+08:00"


def test_position_monitor_replaces_duplicate_rows_and_sums_accounts(
    tmp_path,
    monkeypatch,
):
    monitor, output_dir = make_monitor(tmp_path, monkeypatch)

    def query_position(_symbol, gateway, query_id="", **_kwargs):
        if gateway == "IB_PROXY":
            rows = [
                PositionData(
                    symbol="GC2608",
                    direction=Direction.BUY,
                    volume=2,
                    gateway_name=gateway,
                    account_id="DU1",
                    is_query_snapshot=True,
                    query_id=query_id,
                ),
                PositionData(
                    symbol="GC2608",
                    direction=Direction.BUY,
                    volume=3,
                    gateway_name=gateway,
                    account_id="DU2",
                    is_query_snapshot=True,
                    query_id=query_id,
                ),
            ]
        else:
            rows = [PositionData(
                symbol="au2608",
                direction=Direction.SELL,
                volume=4,
                gateway_name=gateway,
                account_id="CTP1",
                is_query_snapshot=True,
                query_id=query_id,
            )]
        for row in rows:
            monitor.on_position(PositionData(
                symbol=row.symbol,
                direction=row.direction,
                volume=99,
                gateway_name=row.gateway_name,
                account_id=row.account_id,
            ))
            monitor.on_position(PositionData(
                symbol=row.symbol,
                direction=row.direction,
                volume=88,
                gateway_name=row.gateway_name,
                account_id=row.account_id,
                is_query_snapshot=True,
                query_id="another-query",
            ))
            monitor.on_position(row)
            monitor.on_position(row)
        monitor.on_position_sync_done(gateway, "another-query")
        monitor.on_position_sync_done(gateway, query_id)

    monitor.engine.query_position.side_effect = query_position

    assert monitor._sample() is True
    latest = json.loads(
        (output_dir / "latest_success.json").read_text(encoding="utf-8")
    )
    assert latest["gateways"]["IB_PROXY"] == [{
        "symbol": "GC2608",
        "net_pos": 5,
        "long_pos": 5,
        "short_pos": 0,
    }]
    assert latest["gateways"]["CTP"] == [{
        "symbol": "au2608",
        "net_pos": -4,
        "long_pos": 0,
        "short_pos": 4,
    }]


def test_position_monitor_records_query_exception_as_failed_gateway(
    tmp_path,
    monkeypatch,
):
    monitor, output_dir = make_monitor(tmp_path, monkeypatch)

    def query_position(_symbol, gateway, query_id="", **_kwargs):
        if gateway == "CTP":
            raise RuntimeError("position service unavailable")
        monitor.on_position_sync_done(gateway, query_id)

    monitor.engine.query_position.side_effect = query_position

    assert monitor._sample() is False
    status = json.loads((output_dir / "status.json").read_text(encoding="utf-8"))
    assert status["last_attempt_complete"] is False
    assert status["succeeded_gateways"] == ["IB_PROXY"]
    assert status["failed_gateways"] == ["CTP"]
    assert not (output_dir / "latest_success.json").exists()


def test_position_monitor_queries_cached_snapshots_by_default(
    tmp_path,
    monkeypatch,
):
    monitor, _output_dir = make_monitor(tmp_path, monkeypatch)
    monitor.engine.query_position.side_effect = (
        lambda _symbol, gateway, query_id="", **_kwargs: monitor.on_position_sync_done(
            gateway, query_id
        )
    )

    monitor._sample()

    assert monitor.force_refresh is False
    assert monitor.max_age_seconds is None
    kwargs_list = [
        call.kwargs for call in monitor.engine.query_position.call_args_list
    ]
    assert kwargs_list
    assert all(item["force_refresh"] is False for item in kwargs_list)
    assert all(item["max_age_ms"] is None for item in kwargs_list)
