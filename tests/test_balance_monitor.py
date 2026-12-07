import json
import os
from datetime import datetime
from unittest.mock import MagicMock

import pytest

from src.models import AccountData
from src.strategies.impl.BalanceMonitor import BEIJING_TZ, BalanceMonitor
from src.strategies.impl.CtpTapBalanceMonitor import CtpTapBalanceMonitor
from src.strategies.impl.RhBalanceMonitor import RhBalanceMonitor


def make_monitor(tmp_path, monkeypatch):
    output_dir = tmp_path / "BalanceMonitor"
    output_dir.mkdir()
    config_path = output_dir / "config.json"
    config_path.write_text(
        json.dumps({
            "gateways": ["CTP", "IB_PROXY"],
            "usd_cnh": 7.2,
            "yesterday_balance_rmb": 2000,
            "interval_seconds": 3600,
            "response_timeout_seconds": 0.01,
        }),
        encoding="utf-8",
    )
    monkeypatch.setattr(BalanceMonitor, "CONFIG_PATH", str(config_path))
    monkeypatch.setattr(BalanceMonitor, "OUTPUT_DIR", str(output_dir))
    monkeypatch.setattr(
        BalanceMonitor,
        "LATEST_SUCCESS_PATH",
        str(output_dir / "latest_success.json"),
    )
    monkeypatch.setattr(
        BalanceMonitor,
        "STATUS_PATH",
        str(output_dir / "status.json"),
    )
    monkeypatch.setattr(
        BalanceMonitor,
        "MANUAL_INPUTS_PATH",
        str(output_dir / "manual_inputs.json"),
    )
    monkeypatch.setattr(
        BalanceMonitor,
        "_beijing_now",
        staticmethod(lambda: datetime(2026, 6, 29, 14, 30, tzinfo=BEIJING_TZ)),
    )
    engine = MagicMock()
    engine.gateways = {"CTP": MagicMock(), "IB_PROXY": MagicMock()}
    monitor = BalanceMonitor(engine, "BalanceMonitor", {})
    monitor.on_init()
    monitor.active = True
    return monitor, output_dir


def test_balance_monitor_writes_dashboard_snapshot_when_all_gateways_refresh(
    tmp_path,
    monkeypatch,
):
    monitor, output_dir = make_monitor(tmp_path, monkeypatch)

    def query_account(gateway, **_kwargs):
        if gateway == "CTP":
            monitor.on_account(AccountData(
                account_id="ctp",
                balance=1000,
                frozen=0,
                available=800,
                gateway_name="CTP",
                currency="CNY",
            ))
        else:
            monitor.on_account(AccountData(
                account_id="ib",
                balance=100,
                frozen=0,
                available=60,
                gateway_name="IB_PROXY",
                currency="USD",
            ))

    monitor.engine.query_account.side_effect = query_account

    assert monitor._sample(refresh=True) is True

    latest = json.loads(
        (output_dir / "latest_success.json").read_text(encoding="utf-8")
    )
    assert latest["time"] == "2026-06-29T14:30:00+08:00"
    assert latest["manual_inputs"] == {
        "usd_cnh": 7.2,
        "yesterday_balance_rmb": 2000.0,
    }
    assert latest["accounts"]["CTP"]["total_assets"] == 1000
    assert latest["accounts"]["CTP"]["available_funds"] == 800
    assert latest["accounts"]["CTP"]["risk_ratio"] == 0.2
    assert latest["accounts"]["IB_PROXY"]["risk_ratio"] == 0.4
    assert latest["current_total_balance_rmb"] == 1720
    assert latest["pnl_rmb"] == -280
    assert (
        latest["current_total_formula"]
        == "RMB accounts + USD accounts * USD.CNH"
    )
    assert latest["pnl_formula"] == "Current - Yesterday"

    status = json.loads((output_dir / "status.json").read_text(encoding="utf-8"))
    assert status["last_attempt_complete"] is True
    assert status["last_success_time"] == "2026-06-29T14:30:00+08:00"


def test_balance_monitor_failed_sample_does_not_overwrite_latest_success(
    tmp_path,
    monkeypatch,
):
    monitor, output_dir = make_monitor(tmp_path, monkeypatch)

    def successful_query(gateway, **_kwargs):
        monitor.on_account(AccountData(
            account_id=gateway,
            balance=100,
            frozen=0,
            available=50,
            gateway_name=gateway,
            currency="USD" if gateway == "IB_PROXY" else "CNY",
        ))

    monitor.engine.query_account.side_effect = successful_query
    assert monitor._sample(refresh=True) is True
    old_latest = (output_dir / "latest_success.json").read_text(encoding="utf-8")

    def partial_query(gateway, **_kwargs):
        if gateway == "IB_PROXY":
            monitor.on_account(AccountData(
                account_id="ib",
                balance=999,
                frozen=0,
                available=999,
                gateway_name="IB_PROXY",
                currency="USD",
            ))

    monitor.engine.query_account.side_effect = partial_query

    assert monitor._sample(refresh=True) is False
    assert (output_dir / "latest_success.json").read_text(encoding="utf-8") == old_latest

    status = json.loads((output_dir / "status.json").read_text(encoding="utf-8"))
    assert status["last_attempt_complete"] is False
    assert status["succeeded_gateways"] == ["IB_PROXY"]
    assert status["failed_gateways"] == ["CTP"]
    assert status["last_success_time"] == "2026-06-29T14:30:00+08:00"


def test_balance_monitor_manual_inputs_can_override_config_defaults(
    tmp_path,
    monkeypatch,
):
    monitor, output_dir = make_monitor(tmp_path, monkeypatch)
    (output_dir / "manual_inputs.json").write_text(
        json.dumps({"usd_cnh": 7.3, "yesterday_balance_rmb": 3000}),
        encoding="utf-8",
    )

    assert monitor._load_manual_inputs() == {
        "usd_cnh": 7.3,
        "yesterday_balance_rmb": 3000.0,
    }


def test_balance_monitor_supports_both_rh_instances():
    assert {"RH_CN", "RH_GLOBAL"} <= BalanceMonitor.SUPPORTED_GATEWAYS


def test_balance_monitor_does_not_accept_tap_gateway(tmp_path, monkeypatch):
    output_dir = tmp_path / "BalanceMonitor"
    output_dir.mkdir()
    config_path = output_dir / "config.json"
    config_path.write_text(
        json.dumps({
            "gateways": ["CTP", "TAP"],
            "usd_cnh": 7.2,
            "yesterday_balance_rmb": 0,
        }),
        encoding="utf-8",
    )
    monkeypatch.setattr(BalanceMonitor, "CONFIG_PATH", str(config_path))
    engine = MagicMock()
    engine.gateways = {"CTP": MagicMock(), "TAP": MagicMock()}

    with pytest.raises(ValueError, match="Unsupported gateways"):
        BalanceMonitor(engine, "BalanceMonitor", {})

    assert "TAP" not in BalanceMonitor.SUPPORTED_GATEWAYS
    assert "TAP" in CtpTapBalanceMonitor.SUPPORTED_GATEWAYS


def test_balance_monitor_log_prefix_uses_strategy_name(tmp_path, monkeypatch):
    monitor, _ = make_monitor(tmp_path, monkeypatch)
    assert monitor.log_prefix == "[BalanceMonitor]"
    tap_monitor = object.__new__(CtpTapBalanceMonitor)
    tap_monitor.strategy_name = "CtpTapBalanceMonitor"
    assert tap_monitor.log_prefix == "[CtpTapBalanceMonitor]"


def test_ctp_tap_balance_monitor_uses_independent_output_paths():
    assert os.path.normpath(CtpTapBalanceMonitor.CONFIG_PATH) == os.path.normpath(
        "output/CtpTapBalanceMonitor/config.json"
    )
    assert "CtpTapBalanceMonitor" in CtpTapBalanceMonitor.OUTPUT_DIR
    assert "CtpTapBalanceMonitor" in CtpTapBalanceMonitor.LATEST_SUCCESS_PATH
    assert "CtpTapBalanceMonitor" in CtpTapBalanceMonitor.STATUS_PATH
    assert "CtpTapBalanceMonitor" in CtpTapBalanceMonitor.MANUAL_INPUTS_PATH


def test_rh_balance_monitor_uses_independent_output_paths():
    assert os.path.normpath(RhBalanceMonitor.CONFIG_PATH) == os.path.normpath(
        "output/RhBalanceMonitor/config.json"
    )
    assert "RhBalanceMonitor" in RhBalanceMonitor.OUTPUT_DIR
    assert "RhBalanceMonitor" in RhBalanceMonitor.LATEST_SUCCESS_PATH
    assert "RhBalanceMonitor" in RhBalanceMonitor.STATUS_PATH
    assert "RhBalanceMonitor" in RhBalanceMonitor.MANUAL_INPUTS_PATH
    assert RhBalanceMonitor.SUPPORTED_GATEWAYS == {"RH_CN", "TAP"}
    assert RhBalanceMonitor.DEFAULT_USD_GATEWAYS == {"TAP"}


def test_ctp_tap_balance_monitor_defaults_tap_to_usd_when_currency_missing(
    tmp_path,
    monkeypatch,
):
    output_dir = tmp_path / "CtpTapBalanceMonitor"
    output_dir.mkdir()
    config_path = output_dir / "config.json"
    config_path.write_text(
        json.dumps({
            "gateways": ["CTP", "TAP"],
            "usd_cnh": 7.2,
            "yesterday_balance_rmb": 0,
            "interval_seconds": 3600,
            "response_timeout_seconds": 0.01,
        }),
        encoding="utf-8",
    )
    monkeypatch.setattr(CtpTapBalanceMonitor, "CONFIG_PATH", str(config_path))
    monkeypatch.setattr(CtpTapBalanceMonitor, "OUTPUT_DIR", str(output_dir))
    monkeypatch.setattr(
        CtpTapBalanceMonitor,
        "LATEST_SUCCESS_PATH",
        str(output_dir / "latest_success.json"),
    )
    monkeypatch.setattr(
        CtpTapBalanceMonitor,
        "STATUS_PATH",
        str(output_dir / "status.json"),
    )
    monkeypatch.setattr(
        CtpTapBalanceMonitor,
        "MANUAL_INPUTS_PATH",
        str(output_dir / "manual_inputs.json"),
    )
    monkeypatch.setattr(
        CtpTapBalanceMonitor,
        "_beijing_now",
        staticmethod(lambda: datetime(2026, 6, 29, 14, 30, tzinfo=BEIJING_TZ)),
    )
    engine = MagicMock()
    engine.gateways = {"CTP": MagicMock(), "TAP": MagicMock()}
    monitor = CtpTapBalanceMonitor(engine, "CtpTapBalanceMonitor", {})
    monitor.on_init()

    def query_account(gateway, **_kwargs):
        monitor.on_account(AccountData(
            account_id=gateway,
            balance=1000 if gateway == "CTP" else 100,
            frozen=0,
            available=900 if gateway == "CTP" else 80,
            gateway_name=gateway,
            currency="CNY" if gateway == "CTP" else "",
        ))

    monitor.engine.query_account.side_effect = query_account

    assert monitor._sample(refresh=True) is True
    latest = json.loads(
        (output_dir / "latest_success.json").read_text(encoding="utf-8")
    )
    assert latest["accounts"]["TAP"]["currency"] == "USD"
    assert latest["current_total_balance_rmb"] == 1720


def test_rh_balance_monitor_defaults_tap_to_usd_when_currency_missing(
    tmp_path,
    monkeypatch,
):
    output_dir = tmp_path / "RhBalanceMonitor"
    output_dir.mkdir()
    config_path = output_dir / "config.json"
    config_path.write_text(
        json.dumps({
            "gateways": ["RH_CN", "TAP"],
            "usd_cnh": 7.2,
            "yesterday_balance_rmb": 0,
            "interval_seconds": 3600,
            "response_timeout_seconds": 0.01,
        }),
        encoding="utf-8",
    )
    monkeypatch.setattr(RhBalanceMonitor, "CONFIG_PATH", str(config_path))
    monkeypatch.setattr(RhBalanceMonitor, "OUTPUT_DIR", str(output_dir))
    monkeypatch.setattr(
        RhBalanceMonitor,
        "LATEST_SUCCESS_PATH",
        str(output_dir / "latest_success.json"),
    )
    monkeypatch.setattr(
        RhBalanceMonitor,
        "STATUS_PATH",
        str(output_dir / "status.json"),
    )
    monkeypatch.setattr(
        RhBalanceMonitor,
        "MANUAL_INPUTS_PATH",
        str(output_dir / "manual_inputs.json"),
    )
    monkeypatch.setattr(
        RhBalanceMonitor,
        "_beijing_now",
        staticmethod(lambda: datetime(2026, 6, 29, 14, 30, tzinfo=BEIJING_TZ)),
    )
    engine = MagicMock()
    engine.gateways = {"RH_CN": MagicMock(), "TAP": MagicMock()}
    monitor = RhBalanceMonitor(engine, "RhBalanceMonitor", {})
    monitor.on_init()

    def query_account(gateway, **_kwargs):
        assert gateway == "RH_CN"
        monitor.on_account(AccountData(
            account_id=gateway,
            balance=1000,
            frozen=0,
            available=900,
            gateway_name=gateway,
            currency="CNY",
        ))

    def query_fund(gateway, **_kwargs):
        assert gateway == "TAP"
        return {
            "account_id": "P001191A",
            "funds": [
                {
                    "account_id": "P001191A",
                    "currency_group": "HKFE",
                    "currency": "USD",
                    "market_equity": 999,
                    "equity": 100,
                    "available": 80,
                    "trade_rate": 1.0,
                }
            ],
        }

    monitor.engine.query_account.side_effect = query_account
    monitor.engine.query_fund.side_effect = query_fund

    assert monitor._sample(refresh=True) is True
    latest = json.loads(
        (output_dir / "latest_success.json").read_text(encoding="utf-8")
    )
    assert latest["accounts"]["TAP"]["currency"] == "USD"
    assert latest["accounts"]["TAP"]["total_assets"] == 100
    assert latest["current_total_balance_rmb"] == 1720


def test_rh_balance_monitor_aggregates_tap_qryfund_rows_with_trade_rate(
    tmp_path,
    monkeypatch,
):
    output_dir = tmp_path / "RhBalanceMonitor"
    output_dir.mkdir()
    config_path = output_dir / "config.json"
    config_path.write_text(
        json.dumps({
            "gateways": ["RH_CN", "TAP"],
            "usd_cnh": 7.2,
            "yesterday_balance_rmb": 0,
            "interval_seconds": 3600,
            "response_timeout_seconds": 0.01,
        }),
        encoding="utf-8",
    )
    monkeypatch.setattr(RhBalanceMonitor, "CONFIG_PATH", str(config_path))
    monkeypatch.setattr(RhBalanceMonitor, "OUTPUT_DIR", str(output_dir))
    monkeypatch.setattr(
        RhBalanceMonitor,
        "LATEST_SUCCESS_PATH",
        str(output_dir / "latest_success.json"),
    )
    monkeypatch.setattr(
        RhBalanceMonitor,
        "STATUS_PATH",
        str(output_dir / "status.json"),
    )
    monkeypatch.setattr(
        RhBalanceMonitor,
        "MANUAL_INPUTS_PATH",
        str(output_dir / "manual_inputs.json"),
    )
    monkeypatch.setattr(
        RhBalanceMonitor,
        "_beijing_now",
        staticmethod(lambda: datetime(2026, 6, 29, 14, 30, tzinfo=BEIJING_TZ)),
    )
    engine = MagicMock()
    engine.gateways = {"RH_CN": MagicMock(), "TAP": MagicMock()}
    monitor = RhBalanceMonitor(engine, "RhBalanceMonitor", {})
    monitor.on_init()

    funds = [
        {
            "account_id": "P001191A",
            "currency_group": "HKFE",
            "currency": "USD",
            "market_equity": 999999.0,
            "equity": 500000.0,
            "available": 500000.0,
            "trade_rate": 1.0,
        },
        {
            "account_id": "P001191A",
            "currency_group": "OTHER",
            "currency": "CNH",
            "market_equity": 0.0,
            "equity": -2059.99999999964,
            "available": -135379.99999999965,
            "trade_rate": 0.15004,
        },
        {
            "account_id": "P001191A",
            "currency_group": "OTHER",
            "currency": "USD",
            "market_equity": 0.0,
            "equity": -256.00000000017917,
            "available": -222934.72000000023,
            "trade_rate": 1.0,
        },
    ]
    expected_balance = sum(
        row["equity"] * row["trade_rate"] for row in funds
    )
    expected_available = sum(
        row["available"] * row["trade_rate"] for row in funds
    )

    def query_account(gateway, **_kwargs):
        assert gateway == "RH_CN"
        monitor.on_account(AccountData(
            account_id="RH_CN",
            balance=0,
            frozen=0,
            available=0,
            gateway_name="RH_CN",
            currency="CNY",
        ))

    def query_fund(gateway, **_kwargs):
        assert gateway == "TAP"
        return {"account_id": "P001191A", "funds": funds}

    monitor.engine.query_account.side_effect = query_account
    monitor.engine.query_fund.side_effect = query_fund

    assert monitor._sample(refresh=True) is True
    latest = json.loads(
        (output_dir / "latest_success.json").read_text(encoding="utf-8")
    )
    tap = latest["accounts"]["TAP"]
    assert tap["account_id"] == "P001191A"
    assert tap["currency"] == "USD"
    assert tap["total_assets"] == pytest.approx(round(expected_balance, 4))
    assert tap["available_funds"] == pytest.approx(round(expected_available, 4))
    assert latest["current_total_balance_rmb"] == pytest.approx(
        round(expected_balance * 7.2, 4)
    )


def test_rh_balance_monitor_rejects_unsupported_gateways(tmp_path, monkeypatch):
    output_dir = tmp_path / "RhBalanceMonitor"
    output_dir.mkdir()
    config_path = output_dir / "config.json"
    config_path.write_text(
        json.dumps({
            "gateways": ["RH_CN", "CTP"],
            "usd_cnh": 7.2,
            "yesterday_balance_rmb": 0,
        }),
        encoding="utf-8",
    )
    monkeypatch.setattr(RhBalanceMonitor, "CONFIG_PATH", str(config_path))
    engine = MagicMock()
    engine.gateways = {"RH_CN": MagicMock(), "CTP": MagicMock()}

    with pytest.raises(ValueError, match="Unsupported gateways"):
        RhBalanceMonitor(engine, "RhBalanceMonitor", {})


@pytest.mark.parametrize("usd_cnh", [None, 0, -1, "bad"])
def test_balance_monitor_rejects_invalid_manual_fx(tmp_path, monkeypatch, usd_cnh):
    monitor, output_dir = make_monitor(tmp_path, monkeypatch)
    (output_dir / "manual_inputs.json").write_text(
        json.dumps({"usd_cnh": usd_cnh, "yesterday_balance_rmb": 1}),
        encoding="utf-8",
    )

    with pytest.raises(ValueError):
        monitor._load_manual_inputs()
