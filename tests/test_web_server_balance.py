import json

from src.app import web_server


def test_discover_balance_gateways_from_output_config(tmp_path, monkeypatch):
    balance_dir = tmp_path / "BalanceMonitor"
    balance_dir.mkdir()
    config_path = balance_dir / "config.json"
    config_path.write_text(
        json.dumps({"gateways": ["CTP", "IB_PROXY"], "usd_cnh": 7.2}),
        encoding="utf-8",
    )
    monkeypatch.setattr(web_server, "BALANCE_DIR", str(balance_dir))
    monkeypatch.setattr(web_server, "BALANCE_CONFIG_PATH", str(config_path))

    assert web_server._discover_balance_gateways() == [{
        "id": "TOTAL",
        "name": "Total Balance",
        "currency": "RMB",
        "gateways": ["CTP", "IB_PROXY"],
    }]


def test_latest_balance_path_excludes_summary(tmp_path, monkeypatch):
    balance_dir = tmp_path / "BalanceMonitor"
    balance_dir.mkdir()
    history = balance_dir / "IB_PROXY_20260614.json"
    summary = balance_dir / "IB_PROXY_20260614_summary.json"
    history.write_text("[]", encoding="utf-8")
    summary.write_text("{}", encoding="utf-8")
    latest = balance_dir / "IB_PROXY_latest.json"
    latest.write_text("{}", encoding="utf-8")
    monkeypatch.setattr(web_server, "BALANCE_DIR", str(balance_dir))

    assert web_server._latest_balance_path("IB_PROXY") == str(history)
    assert web_server._latest_balance_path("IB_PROXY", summary=True) == str(summary)


def test_aggregate_balance_history_sums_gateways_in_rmb(tmp_path, monkeypatch):
    balance_dir = tmp_path / "BalanceMonitor"
    balance_dir.mkdir()
    config_path = balance_dir / "config.json"
    config_path.write_text(
        json.dumps({"gateways": ["CTP", "IB_PROXY"], "usd_cnh": 7.2}),
        encoding="utf-8",
    )
    (balance_dir / "CTP_20260615.json").write_text(
        json.dumps([{
            "timestamp_ms": 1000,
            "time": "2026-06-15T10:00:00+08:00",
            "balance_rmb": 1000,
        }]),
        encoding="utf-8",
    )
    (balance_dir / "IB_PROXY_20260615.json").write_text(
        json.dumps([{
            "timestamp_ms": 1000,
            "time": "2026-06-15T10:00:00+08:00",
            "balance_rmb": 720,
        }]),
        encoding="utf-8",
    )
    monkeypatch.setattr(web_server, "BALANCE_DIR", str(balance_dir))
    monkeypatch.setattr(web_server, "BALANCE_CONFIG_PATH", str(config_path))

    assert web_server._aggregate_balance_history() == [{
        "timestamp_ms": 1000,
        "time": "2026-06-15T10:00:00+08:00",
        "gateway": "TOTAL",
        "currency": "RMB",
        "balance_rmb": 1720,
        "ctp_balance_rmb": 1000,
        "ib_proxy_balance_rmb": 720,
    }]


def test_aggregate_balance_history_skips_incomplete_samples(tmp_path, monkeypatch):
    balance_dir = tmp_path / "BalanceMonitor"
    balance_dir.mkdir()
    config_path = balance_dir / "config.json"
    config_path.write_text(
        json.dumps({"gateways": ["CTP", "IB_PROXY"], "usd_cnh": 7.2}),
        encoding="utf-8",
    )
    (balance_dir / "CTP_20260615.json").write_text(
        json.dumps([{"timestamp_ms": 1000, "balance_rmb": 1000}]),
        encoding="utf-8",
    )
    monkeypatch.setattr(web_server, "BALANCE_DIR", str(balance_dir))
    monkeypatch.setattr(web_server, "BALANCE_CONFIG_PATH", str(config_path))

    assert web_server._aggregate_balance_history() == []


def test_aggregate_balance_latest_uses_live_snapshots_and_session_baseline(
    tmp_path,
    monkeypatch,
):
    balance_dir = tmp_path / "BalanceMonitor"
    balance_dir.mkdir()
    config_path = balance_dir / "config.json"
    config_path.write_text(
        json.dumps({"gateways": ["CTP", "IB_PROXY"], "usd_cnh": 7.2}),
        encoding="utf-8",
    )
    (balance_dir / "CTP_latest.json").write_text(
        json.dumps({
            "timestamp_ms": 2000,
            "time": "2026-06-15T10:00:01+08:00",
            "balance_rmb": 1100,
            "initial_balance_rmb": 1000,
        }),
        encoding="utf-8",
    )
    (balance_dir / "IB_PROXY_latest.json").write_text(
        json.dumps({
            "timestamp_ms": 3000,
            "time": "2026-06-15T10:00:02+08:00",
            "balance_rmb": 756,
            "initial_balance_rmb": 720,
        }),
        encoding="utf-8",
    )
    monkeypatch.setattr(web_server, "BALANCE_DIR", str(balance_dir))
    monkeypatch.setattr(web_server, "BALANCE_CONFIG_PATH", str(config_path))

    latest = web_server._aggregate_balance_latest()

    assert latest["timestamp_ms"] == 3000
    assert latest["balance_rmb"] == 1856
    assert latest["ctp_balance_rmb"] == 1100
    assert latest["ib_proxy_balance_rmb"] == 756
    assert latest["initial_balance_rmb"] == 1720
    assert latest["net_profit_rmb"] == 136


def test_balance_dashboard_manual_inputs_round_trip(tmp_path, monkeypatch):
    balance_dir = tmp_path / "BalanceMonitor"
    balance_dir.mkdir()
    manual_path = balance_dir / "manual_inputs.json"
    manual_path.write_text(
        json.dumps({"usd_cnh": 7.25, "yesterday_balance_rmb": 2000}),
        encoding="utf-8",
    )
    monkeypatch.setattr(
        web_server,
        "BALANCE_DASHBOARD_MANUAL_INPUTS_PATH",
        str(manual_path),
    )

    assert web_server._load_balance_manual_inputs() == {
        "usd_cnh": 7.25,
        "yesterday_balance_rmb": 2000,
    }


def test_ctp_tap_balance_dashboard_uses_independent_manual_inputs(
    tmp_path,
    monkeypatch,
):
    original_dir = tmp_path / "BalanceMonitor"
    ctp_tap_dir = tmp_path / "CtpTapBalanceMonitor"
    original_dir.mkdir()
    ctp_tap_dir.mkdir()
    original_manual_path = original_dir / "manual_inputs.json"
    original_manual_path.write_text(
        json.dumps({"usd_cnh": 7.25, "yesterday_balance_rmb": 2000}),
        encoding="utf-8",
    )
    (ctp_tap_dir / "manual_inputs.json").write_text(
        json.dumps({"usd_cnh": 7.1, "yesterday_balance_rmb": 3000}),
        encoding="utf-8",
    )
    monkeypatch.setattr(
        web_server,
        "BALANCE_DASHBOARD_MANUAL_INPUTS_PATH",
        str(original_manual_path),
    )
    monkeypatch.setitem(
        web_server.BALANCE_DASHBOARD_ROOTS,
        "CtpTapBalanceMonitor",
        str(ctp_tap_dir),
    )

    assert web_server._load_balance_manual_inputs("BalanceMonitor") == {
        "usd_cnh": 7.25,
        "yesterday_balance_rmb": 2000,
    }
    assert web_server._load_balance_manual_inputs("CtpTapBalanceMonitor") == {
        "usd_cnh": 7.1,
        "yesterday_balance_rmb": 3000,
    }


def test_rh_balance_dashboard_uses_independent_manual_inputs(
    tmp_path,
    monkeypatch,
):
    rh_dir = tmp_path / "RhBalanceMonitor"
    rh_dir.mkdir()
    (rh_dir / "manual_inputs.json").write_text(
        json.dumps({"usd_cnh": 7.05, "yesterday_balance_rmb": 4000}),
        encoding="utf-8",
    )
    monkeypatch.setitem(
        web_server.BALANCE_DASHBOARD_ROOTS,
        "RhBalanceMonitor",
        str(rh_dir),
    )

    assert web_server._load_balance_manual_inputs("RhBalanceMonitor") == {
        "usd_cnh": 7.05,
        "yesterday_balance_rmb": 4000,
    }


def test_balance_dashboard_manual_inputs_validation():
    assert web_server._parse_positive_number("7.2", "usd_cnh") == 7.2
    assert (
        web_server._parse_non_negative_number("0", "yesterday_balance_rmb")
        == 0
    )


def test_list_balance_dashboards_follows_enabled_strategy_sections(
    tmp_path,
    monkeypatch,
):
    original_dir = tmp_path / "BalanceMonitor"
    ctp_tap_dir = tmp_path / "CtpTapBalanceMonitor"
    original_dir.mkdir()
    ctp_tap_dir.mkdir()
    (original_dir / "config.json").write_text(
        json.dumps({"gateways": ["CTP", "IB_PROXY"]}),
        encoding="utf-8",
    )
    (ctp_tap_dir / "config.json").write_text(
        json.dumps({"gateways": ["CTP", "TAP"]}),
        encoding="utf-8",
    )
    strategy_config = tmp_path / "config.ini"
    strategy_config.write_text("[CtpTapBalanceMonitor]\n", encoding="utf-8")

    monkeypatch.setattr(web_server, "STRATEGY_CONFIG_PATH", str(strategy_config))
    monkeypatch.setattr(
        web_server,
        "BALANCE_DASHBOARD_ROOTS",
        {
            "BalanceMonitor": str(original_dir),
            "CtpTapBalanceMonitor": str(ctp_tap_dir),
        },
    )

    dashboards = web_server._list_balance_dashboards()
    assert [item["id"] for item in dashboards] == ["CtpTapBalanceMonitor"]
    assert dashboards[0]["gateways"] == ["CTP", "TAP"]
    assert dashboards[0]["totalFormula"] == "CTP + TAP * USD.CNH"


def test_list_rh_balance_dashboard_from_enabled_strategy_section(
    tmp_path,
    monkeypatch,
):
    rh_dir = tmp_path / "RhBalanceMonitor"
    rh_dir.mkdir()
    (rh_dir / "config.json").write_text(
        json.dumps({"gateways": ["RH_CN", "TAP"]}),
        encoding="utf-8",
    )
    strategy_config = tmp_path / "config.ini"
    strategy_config.write_text("[RhBalanceMonitor]\n", encoding="utf-8")

    monkeypatch.setattr(web_server, "STRATEGY_CONFIG_PATH", str(strategy_config))
    monkeypatch.setattr(
        web_server,
        "BALANCE_DASHBOARD_ROOTS",
        {
            "BalanceMonitor": str(tmp_path / "missing-original"),
            "CtpTapBalanceMonitor": str(tmp_path / "missing-tap"),
            "RhBalanceMonitor": str(rh_dir),
        },
    )

    dashboards = web_server._list_balance_dashboards()
    assert [item["id"] for item in dashboards] == ["RhBalanceMonitor"]
    assert dashboards[0]["gateways"] == ["RH_CN", "TAP"]
    assert dashboards[0]["totalFormula"] == "RH_CN + TAP * USD.CNH"


def test_list_balance_dashboards_falls_back_to_output_configs(
    tmp_path,
    monkeypatch,
):
    original_dir = tmp_path / "BalanceMonitor"
    original_dir.mkdir()
    (original_dir / "config.json").write_text(
        json.dumps({"gateways": ["CTP", "IB_PROXY"]}),
        encoding="utf-8",
    )
    monkeypatch.setattr(
        web_server,
        "STRATEGY_CONFIG_PATH",
        str(tmp_path / "missing.ini"),
    )
    monkeypatch.setattr(
        web_server,
        "BALANCE_DASHBOARD_ROOTS",
        {
            "BalanceMonitor": str(original_dir),
            "CtpTapBalanceMonitor": str(tmp_path / "missing-tap"),
            "RhBalanceMonitor": str(tmp_path / "missing-rh"),
        },
    )

    dashboards = web_server._list_balance_dashboards()
    assert [item["id"] for item in dashboards] == ["BalanceMonitor"]
    assert dashboards[0]["gateways"] == ["CTP", "IB_PROXY"]
    assert dashboards[0]["totalFormula"] == "CTP + IB * USD.CNH"
