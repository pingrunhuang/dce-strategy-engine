import os
import configparser
import json
from unittest.mock import MagicMock, patch

import pytest

import run_engine
from tests.route_config import same_gateway_routes


@pytest.mark.parametrize("value", ["0", "false", "False", "no", "off", " OFF "])
def test_env_enabled_recognizes_false_values(value):
    with patch.dict(os.environ, {"ENABLE_TEST_GATEWAY": value}):
        assert run_engine.env_enabled("ENABLE_TEST_GATEWAY") is False


@pytest.mark.parametrize("value", ["1", "true", "True", "yes", "on", " ON "])
def test_env_enabled_recognizes_true_values(value):
    with patch.dict(os.environ, {"ENABLE_TEST_GATEWAY": value}):
        assert run_engine.env_enabled("ENABLE_TEST_GATEWAY") is True


def test_env_enabled_uses_default_when_variable_is_missing():
    with patch.dict(os.environ, {}, clear=True):
        assert run_engine.env_enabled("ENABLE_TEST_GATEWAY") is True
        assert run_engine.env_enabled("ENABLE_TEST_GATEWAY", default=False) is False


def test_parse_args_accepts_strategy_config_path():
    args = run_engine.parse_args(["--config", "configs/gc/config.ini"])

    assert args.config == "configs/gc/config.ini"


def test_load_strategy_config_reads_sections(tmp_path):
    config_path = tmp_path / "config.ini"
    config_path.write_text(
        "[ExampleStrategy]\nsymbols = "
        + json.dumps(same_gateway_routes({"CTP": ["au2608"]}))
        + "\n",
        encoding="utf-8",
    )

    config = run_engine.load_strategy_config(str(config_path))

    assert config.sections() == ["ExampleStrategy"]


def test_load_strategy_config_rejects_missing_file(tmp_path):
    with pytest.raises(FileNotFoundError):
        run_engine.load_strategy_config(str(tmp_path / "missing.ini"))


def test_disabled_gateways_are_not_constructed():
    config = configparser.ConfigParser()
    engine = MagicMock()
    engine.gateways = {}

    disabled = {
        "ENABLE_ATP": "false",
        "ENABLE_CTP": "false",
        "ENABLE_RH_CN": "false",
        "ENABLE_RH_GLOBAL": "false",
        "ENABLE_IB_PROXY": "false",
        "ENABLE_TAP": "false",
        "ENABLE_LME": "false",
    }

    with (
        patch.dict(os.environ, disabled),
        patch.object(run_engine, "load_strategy_config", return_value=config),
        patch.object(run_engine, "TradingEngine", return_value=engine),
        patch.object(run_engine, "AtpProxyGateway") as atp_gateway,
        patch.object(run_engine, "CtpGateway") as ctp_gateway,
        patch.object(run_engine, "RhGateway") as rh_gateway,
        patch.object(run_engine, "IbProxyGateway") as ib_proxy_gateway,
        patch.object(run_engine, "TapGateway") as tap_gateway,
        patch.object(run_engine, "LmeGateway") as lme_gateway,
    ):
        exit_code = run_engine.run("configs/test/config.ini")

    atp_gateway.assert_not_called()
    ctp_gateway.assert_not_called()
    rh_gateway.assert_not_called()
    ib_proxy_gateway.assert_not_called()
    tap_gateway.assert_not_called()
    lme_gateway.assert_not_called()
    engine.start.assert_not_called()
    assert exit_code == 1


def test_ctp_proxy_static_strategy_id_is_configurable():
    config = configparser.ConfigParser()
    config.add_section("ExampleStrategy")
    config.set(
        "ExampleStrategy",
        "symbols",
        json.dumps(same_gateway_routes({"CTP": ["au2608"]})),
    )
    engine = MagicMock()
    gateway = MagicMock()
    gateway.connect.return_value = False

    env = {
        "ENABLE_CTP": "true",
        "ENABLE_RH_CN": "false",
        "ENABLE_RH_GLOBAL": "false",
        "ENABLE_IB_PROXY": "false",
        "ENABLE_TAP": "false",
        "ENABLE_LME": "false",
        "CTP_PROXY_HOST": "ctp-proxy",
        "CTP_PROXY_PUB_PORT": "5565",
        "CTP_PROXY_REP_PORT": "5566",
        "CTP_PROXY_CLIENT_ID": "engine-01",
        "CTP_PROXY_STRATEGY_ID": "arb-au",
        "CTP_GATEWAY_ENABLE_MD": "true",
        "CTP_GATEWAY_ENABLE_TD": "false",
    }

    with (
        patch.dict(os.environ, env, clear=True),
        patch.object(run_engine, "load_strategy_config", return_value=config),
        patch.object(run_engine, "TradingEngine", return_value=engine),
        patch.object(run_engine, "CtpGateway", return_value=gateway) as ctp_gateway,
    ):
        exit_code = run_engine.run("configs/test/config.ini")

    assert exit_code == 1
    ctp_config = ctp_gateway.call_args.args[1]
    assert ctp_config["ZMQ_HOST"] == "ctp-proxy"
    assert ctp_config["ZMQ_PUB_PORT"] == 5565
    assert ctp_config["ZMQ_REP_PORT"] == 5566
    assert ctp_config["ClientID"] == "engine-01"
    assert ctp_config["StrategyID"] == "arb-au"
    assert ctp_config["EnableMD"] is True
    assert ctp_config["EnableTD"] is False


def test_enabled_atp_gateway_receives_proxy_config():
    config = configparser.ConfigParser()
    config.add_section("NickelStrategy")
    config.set(
        "NickelStrategy",
        "symbols",
        json.dumps(same_gateway_routes({"ATP": ["NI3M-LME"]})),
    )
    engine = MagicMock()
    engine.gateways = {}
    gateway = MagicMock()
    gateway.connect.return_value = False
    env = {
        "ENABLE_ATP": "true",
        "ENABLE_CTP": "false",
        "ENABLE_RH_CN": "false",
        "ENABLE_RH_GLOBAL": "false",
        "ENABLE_IB_PROXY": "false",
        "ENABLE_TAP": "false",
        "ENABLE_LME": "false",
        "ATP_PROXY_HOST": "127.0.0.1",
        "ATP_PROXY_PUB_PORT": "5585",
        "ATP_PROXY_REP_PORT": "5586",
        "ATP_PROXY_CLIENT_ID": "engine-test",
        "ATP_GATEWAY_ENABLE_MD": "false",
        "ATP_GATEWAY_ENABLE_TD": "true",
    }

    with (
        patch.dict(os.environ, env, clear=True),
        patch.object(run_engine, "load_strategy_config", return_value=config),
        patch.object(run_engine, "TradingEngine", return_value=engine),
        patch.object(
            run_engine,
            "AtpProxyGateway",
            return_value=gateway,
        ) as atp_gateway,
    ):
        exit_code = run_engine.run("configs/test/config.ini")

    assert exit_code == 1
    atp_config = atp_gateway.call_args.args[1]
    assert atp_config["ATP_PROXY_HOST"] == "127.0.0.1"
    assert atp_config["ATP_PROXY_PUB_PORT"] == 5585
    assert atp_config["ATP_PROXY_REP_PORT"] == 5586
    assert atp_config["ATP_PROXY_CLIENT_ID"] == "engine-test"
    assert atp_config["Symbols"] == ["NI3M-LME"]
    assert atp_config["EnableMD"] is False
    assert atp_config["EnableTD"] is True


def test_rh_proxy_instances_have_independent_enable_flags_and_configs():
    config = configparser.ConfigParser()
    config.add_section("CrossMarketStrategy")
    config.set(
        "CrossMarketStrategy",
        "symbols",
        json.dumps(
            same_gateway_routes({"RH_CN": ["sc2610"], "RH_GLOBAL": ["BRN2610"]})
        ),
    )
    engine = MagicMock()
    engine.gateways = {}
    cn_gateway = MagicMock()
    cn_gateway.connect.return_value = True
    global_gateway = MagicMock()
    global_gateway.connect.return_value = False
    env = {
        "ENABLE_ATP": "false",
        "ENABLE_CTP": "false",
        "ENABLE_RH_CN": "true",
        "ENABLE_RH_GLOBAL": "true",
        "ENABLE_IB_PROXY": "false",
        "ENABLE_TAP": "false",
        "ENABLE_LME": "false",
        "RH_CN_PROXY_HOST": "rh-proxy-cn",
        "RH_CN_PROXY_PUB_PORT": "5595",
        "RH_CN_PROXY_REP_PORT": "5596",
        "RH_CN_PROXY_CLIENT_ID": "engine-rh-cn",
        "RH_CN_PROXY_STRATEGY_ID": "domestic",
        "RH_CN_GATEWAY_ENABLE_MD": "false",
        "RH_CN_GATEWAY_ENABLE_TD": "true",
        "RH_GLOBAL_PROXY_HOST": "rh-proxy-global",
        "RH_GLOBAL_PROXY_PUB_PORT": "5605",
        "RH_GLOBAL_PROXY_REP_PORT": "5606",
        "RH_GLOBAL_PROXY_CLIENT_ID": "engine-rh-global",
        "RH_GLOBAL_PROXY_STRATEGY_ID": "global",
        "RH_GLOBAL_GATEWAY_ENABLE_MD": "true",
        "RH_GLOBAL_GATEWAY_ENABLE_TD": "false",
    }

    with (
        patch.dict(os.environ, env, clear=True),
        patch.object(run_engine, "load_strategy_config", return_value=config),
        patch.object(run_engine, "TradingEngine", return_value=engine),
        patch.object(
            run_engine,
            "RhGateway",
            side_effect=[cn_gateway, global_gateway],
        ) as rh_gateway,
    ):
        exit_code = run_engine.run("configs/test/config.ini")

    assert exit_code == 1
    cn_call, global_call = rh_gateway.call_args_list
    cn_config = cn_call.args[1]
    assert cn_call.kwargs["gateway_name"] == "RH_CN"
    assert cn_config["ZMQ_HOST"] == "rh-proxy-cn"
    assert cn_config["ZMQ_PUB_PORT"] == 5595
    assert cn_config["ZMQ_REP_PORT"] == 5596
    assert cn_config["ClientID"] == "engine-rh-cn"
    assert cn_config["StrategyID"] == "domestic"
    assert cn_config["Symbols"] == ["sc2610"]
    assert cn_config["EnableMD"] is False
    assert cn_config["EnableTD"] is True

    global_config = global_call.args[1]
    assert global_call.kwargs["gateway_name"] == "RH_GLOBAL"
    assert global_config["ZMQ_HOST"] == "rh-proxy-global"
    assert global_config["ZMQ_PUB_PORT"] == 5605
    assert global_config["ZMQ_REP_PORT"] == 5606
    assert global_config["ClientID"] == "engine-rh-global"
    assert global_config["StrategyID"] == "global"
    assert global_config["Symbols"] == ["BRN2610"]
    assert global_config["EnableMD"] is True
    assert global_config["EnableTD"] is False

def test_enabled_lme_gateway_receives_proxy_config():
    config = configparser.ConfigParser()
    config.add_section("NickelStrategy")
    config.set(
        "NickelStrategy",
        "symbols",
        json.dumps(same_gateway_routes({"LME": ["LME:F:NI:3M"]})),
    )
    engine = MagicMock()
    engine.gateways = {}
    gateway = MagicMock()
    gateway.connect.return_value = False
    env = {
        "ENABLE_ATP": "false",
        "ENABLE_CTP": "false",
        "ENABLE_RH_CN": "false",
        "ENABLE_RH_GLOBAL": "false",
        "ENABLE_IB_PROXY": "false",
        "ENABLE_TAP": "false",
        "ENABLE_LME": "true",
        "LME_PROXY_HOST": "116.239.24.112",
        "LME_PROXY_PUB_PORT": "25586",
        "LME_PROXY_REP_PORT": "25585",
        "LME_PROXY_CLIENT_ID": "engine-lme",
        "LME_PROXY_STRATEGY_ID": "nickel",
        "LME_GATEWAY_ENABLE_MD": "true",
        "LME_GATEWAY_ENABLE_TD": "false",
    }

    with (
        patch.dict(os.environ, env, clear=True),
        patch.object(run_engine, "load_strategy_config", return_value=config),
        patch.object(run_engine, "TradingEngine", return_value=engine),
        patch.object(run_engine, "LmeGateway", return_value=gateway) as lme_gateway,
    ):
        exit_code = run_engine.run("configs/test/config.ini")

    assert exit_code == 1
    lme_gateway.assert_called_once()
    connect_config = gateway.connect.call_args.args[0]
    assert connect_config["ZMQ_HOST"] == "116.239.24.112"
    assert connect_config["ZMQ_PUB_PORT"] == 25586
    assert connect_config["ZMQ_REP_PORT"] == 25585
    assert connect_config["ClientID"] == "engine-lme"
    assert connect_config["StrategyID"] == "nickel"
    assert connect_config["Symbols"] == ["LME:F:NI:3M"]
    assert connect_config["EnableMD"] is True
    assert connect_config["EnableTD"] is False
