import configparser
import json

from run_engine import load_balance_monitor_gateways


def test_empty_balance_monitor_section_loads_gateways_from_output(
    tmp_path,
    monkeypatch,
):
    output_dir = tmp_path / "output" / "BalanceMonitor"
    output_dir.mkdir(parents=True)
    (output_dir / "config.json").write_text(
        json.dumps({"gateways": ["CTP", "IB_PROXY"], "usd_cnh": 7.2}),
        encoding="utf-8",
    )
    config = configparser.ConfigParser()
    config.add_section("BalanceMonitor")
    monkeypatch.chdir(tmp_path)

    assert load_balance_monitor_gateways(config) == {"CTP", "IB_PROXY"}


def test_ctp_tap_balance_monitor_section_loads_gateways_from_own_output(
    tmp_path,
    monkeypatch,
):
    output_dir = tmp_path / "output" / "CtpTapBalanceMonitor"
    output_dir.mkdir(parents=True)
    (output_dir / "config.json").write_text(
        json.dumps({"gateways": ["CTP", "TAP"], "usd_cnh": 7.2}),
        encoding="utf-8",
    )
    config = configparser.ConfigParser()
    config.add_section("CtpTapBalanceMonitor")
    monkeypatch.chdir(tmp_path)

    assert load_balance_monitor_gateways(config) == {"CTP", "TAP"}


def test_rh_balance_monitor_section_loads_gateways_from_own_output(
    tmp_path,
    monkeypatch,
):
    output_dir = tmp_path / "output" / "RhBalanceMonitor"
    output_dir.mkdir(parents=True)
    (output_dir / "config.json").write_text(
        json.dumps({"gateways": ["RH_CN", "TAP"], "usd_cnh": 7.2}),
        encoding="utf-8",
    )
    config = configparser.ConfigParser()
    config.add_section("RhBalanceMonitor")
    monkeypatch.chdir(tmp_path)

    assert load_balance_monitor_gateways(config) == {"RH_CN", "TAP"}


def test_balance_monitor_output_config_is_ignored_without_enable_section():
    config = configparser.ConfigParser()
    assert load_balance_monitor_gateways(config) == set()
