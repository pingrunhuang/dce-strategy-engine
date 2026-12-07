import configparser
import json

from run_engine import load_position_monitor_gateways


def test_empty_position_monitor_section_loads_gateways_from_output(
    tmp_path,
    monkeypatch,
):
    output_dir = tmp_path / "output" / "PositionMonitor"
    output_dir.mkdir(parents=True)
    (output_dir / "config.json").write_text(
        json.dumps({"gateways": ["CTP", "IB_PROXY"]}),
        encoding="utf-8",
    )
    config = configparser.ConfigParser()
    config.add_section("PositionMonitor")
    monkeypatch.chdir(tmp_path)

    assert load_position_monitor_gateways(config) == {"CTP", "IB_PROXY"}


def test_position_monitor_output_config_is_ignored_without_enable_section():
    config = configparser.ConfigParser()
    assert load_position_monitor_gateways(config) == set()
