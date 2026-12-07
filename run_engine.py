import argparse
import os
import json
import configparser
import faulthandler
import signal
import threading

from src.engine import TradingEngine
from src.gateways.atp_proxy import AtpProxyGateway
from src.gateways.ctp import CtpGateway
from src.gateways.ib_proxy import IbProxyGateway
from src.gateways.rh import RhGateway
from src.gateways.tap import TapGateway
from src.gateways.lme import LmeGateway

from dotenv import load_dotenv
from src.logger import ENGINE_LOGGER
from src.constants import (
    DEFAULT_GATEWAY_TIMEOUT_SECONDS,
    TRUE_VALUES,
    IbProxyTopicMode,
)
from src.models import GatewayName
from src.instrument_routes import InstrumentRouteConfigError, parse_instrument_routes

# Enable fault handler for segfaults
faulthandler.enable()

# 加载 .env 文件 (Gateway/Auth 配置)
load_dotenv()


RH_GATEWAY_SPECS = (
    (GatewayName.RH_CN, 5595, 5596),
    (GatewayName.RH_GLOBAL, 5605, 5606),
)

BALANCE_MONITOR_SECTIONS = (
    "BalanceMonitor",
    "CtpTapBalanceMonitor",
    "RhBalanceMonitor",
)

def env_enabled(name: str, default: bool = True) -> bool:
    value = os.getenv(name)
    if value is None:
        return default
    return value.strip().lower() in TRUE_VALUES

def env_int(name: str, default: int) -> int:
    value = os.getenv(name)
    if value is None:
        return default
    try:
        return int(value.strip())
    except ValueError:
        ENGINE_LOGGER.error(f"Invalid integer env var {name}={value!r}; using {default}")
        return default

def parse_args(argv=None):
    parser = argparse.ArgumentParser(description="Multi-market trading engine")
    parser.add_argument(
        "--config",
        default="config.ini",
        help="Strategy config path (default: config.ini)",
    )
    return parser.parse_args(argv)

def load_strategy_config(config_path: str):
    if not os.path.isfile(config_path):
        raise FileNotFoundError(f"Strategy config does not exist: {config_path}")

    config_ini = configparser.ConfigParser()
    config_ini.read(config_path, encoding="utf-8")
    if not config_ini.sections():
        raise ValueError(f"Strategy config has no sections: {config_path}")
    return config_ini

def _load_balance_monitor_section_gateways(config_ini, section: str) -> set[str]:
    if not config_ini.has_section(section):
        return set()

    config_path = os.path.join("output", section, "config.json")
    try:
        with open(config_path, "r", encoding="utf-8") as file:
            config = json.load(file)
    except (FileNotFoundError, json.JSONDecodeError, OSError) as exc:
        raise ValueError(
            f"Cannot load enabled {section} config: {config_path}"
        ) from exc

    raw_gateways = config.get("gateways")
    if not isinstance(raw_gateways, list) or not raw_gateways:
        raise ValueError(f"{section} gateways must be a non-empty array")
    return {str(gateway).strip().upper() for gateway in raw_gateways}


def load_balance_monitor_gateways(config_ini) -> set[str]:
    """Return account-only gateways requested by enabled balance monitors."""
    gateways = set()
    for section in BALANCE_MONITOR_SECTIONS:
        gateways.update(_load_balance_monitor_section_gateways(config_ini, section))
    return gateways

def load_position_monitor_gateways(config_ini) -> set[str]:
    """Return position-only gateways requested by an enabled PositionMonitor."""
    if not config_ini.has_section("PositionMonitor"):
        return set()

    config_path = os.path.join("output", "PositionMonitor", "config.json")
    try:
        with open(config_path, "r", encoding="utf-8") as file:
            config = json.load(file)
    except (FileNotFoundError, json.JSONDecodeError, OSError) as exc:
        raise ValueError(
            f"Cannot load enabled PositionMonitor config: {config_path}"
        ) from exc

    raw_gateways = config.get("gateways")
    if not isinstance(raw_gateways, list) or not raw_gateways:
        raise ValueError("PositionMonitor gateways must be a non-empty array")
    return {str(gateway).strip().upper() for gateway in raw_gateways}

def run(config_path: str = "config.ini") -> int:
    # 1. 加载策略配置
    config_ini = load_strategy_config(config_path)
    ENGINE_LOGGER.info(f"加载策略配置: {os.path.abspath(config_path)}")
    
    # Market-data subscriptions and trading gateway activation are independent.
    gateway_symbols = {
        GatewayName.ATP.value: set(),
        GatewayName.CTP.value: set(),
        GatewayName.RH_CN.value: set(),
        GatewayName.RH_GLOBAL.value: set(),
        GatewayName.IB_PROXY.value: set(),
        GatewayName.TAP.value: set(),
        GatewayName.LME.value: set(),
    }
    td_gateways: set[str] = set()
    route_requirements: list[tuple[str, str, str, str, str]] = []

    for section in config_ini.sections():
        if config_ini.has_option(section, "symbols"):
            symbols_str = config_ini.get(section, "symbols").strip()
            if not symbols_str:
                continue
            
            try:
                routes = parse_instrument_routes(symbols_str, section)
            except InstrumentRouteConfigError as exc:
                ENGINE_LOGGER.error(str(exc))
                raise
            for route in routes.values():
                if route.md.gateway not in gateway_symbols:
                    ENGINE_LOGGER.error(f"Unsupported md gateway: {route.md.gateway}")
                    continue
                gateway_symbols[route.md.gateway].add(route.md.symbol)
                td_gateways.add(route.td.gateway)
                route_requirements.extend((
                    (section, route.symbol, "md", route.md.gateway, route.md.symbol),
                    (section, route.symbol, "td", route.td.gateway, route.td.symbol),
                ))

    account_only_gateways = load_balance_monitor_gateways(config_ini)
    position_only_gateways = load_position_monitor_gateways(config_ini)
    
    # 2. 准备 Gateway 配置 (.env)
    reconnect_max_attempts = env_int("GATEWAY_RECONNECT_MAX_ATTEMPTS", 5)
    reconnect_initial_delay = env_int("GATEWAY_RECONNECT_INITIAL_DELAY_SECONDS", 2)
    reconnect_max_delay = env_int("GATEWAY_RECONNECT_MAX_DELAY_SECONDS", 60)

    ctp_config = {
        "EnableMD": env_enabled("CTP_GATEWAY_ENABLE_MD"),
        "EnableTD": env_enabled("CTP_GATEWAY_ENABLE_TD"),
        "ZMQ_HOST": os.getenv("CTP_PROXY_HOST", "127.0.0.1"),
        "ZMQ_PUB_PORT": env_int("CTP_PROXY_PUB_PORT", 5565),
        "ZMQ_REP_PORT": env_int("CTP_PROXY_REP_PORT", 5566),
        "ClientID": os.getenv("CTP_PROXY_CLIENT_ID", "multi-market-engine"),
        "StrategyID": os.getenv("CTP_PROXY_STRATEGY_ID", "default"),
        "CommandTimeoutMs": env_int("CTP_PROXY_COMMAND_TIMEOUT_MS", 10_000),
        "HeartbeatIntervalSeconds": env_int(
            "CTP_PROXY_HEARTBEAT_INTERVAL_SECONDS",
            10,
        ),
        "Symbols": list(gateway_symbols[GatewayName.CTP.value]),
        "ReconnectMaxAttempts": env_int("CTP_RECONNECT_MAX_ATTEMPTS", reconnect_max_attempts),
        "ReconnectInitialDelaySeconds": reconnect_initial_delay,
        "ReconnectMaxDelaySeconds": reconnect_max_delay,
    }

    rh_configs = {}
    for gateway_name, default_pub_port, default_rep_port in RH_GATEWAY_SPECS:
        prefix = gateway_name.value
        rh_configs[gateway_name] = {
            "EnableMD": env_enabled(f"{prefix}_GATEWAY_ENABLE_MD"),
            "EnableTD": env_enabled(f"{prefix}_GATEWAY_ENABLE_TD"),
            "ZMQ_HOST": os.getenv(f"{prefix}_PROXY_HOST", "127.0.0.1"),
            "ZMQ_PUB_PORT": env_int(
                f"{prefix}_PROXY_PUB_PORT", default_pub_port
            ),
            "ZMQ_REP_PORT": env_int(
                f"{prefix}_PROXY_REP_PORT", default_rep_port
            ),
            "ClientID": os.getenv(
                f"{prefix}_PROXY_CLIENT_ID", "multi-market-engine"
            ),
            "StrategyID": os.getenv(
                f"{prefix}_PROXY_STRATEGY_ID", "default"
            ),
            "CommandTimeoutMs": env_int(
                f"{prefix}_PROXY_COMMAND_TIMEOUT_MS", 10_000
            ),
            "HeartbeatIntervalSeconds": env_int(
                f"{prefix}_PROXY_HEARTBEAT_INTERVAL_SECONDS", 10
            ),
            "Symbols": list(gateway_symbols[gateway_name.value]),
            "ReconnectMaxAttempts": env_int(
                f"{prefix}_RECONNECT_MAX_ATTEMPTS", reconnect_max_attempts
            ),
            "ReconnectInitialDelaySeconds": reconnect_initial_delay,
            "ReconnectMaxDelaySeconds": reconnect_max_delay,
        }

    atp_proxy_config = {
        "EnableMD": env_enabled("ATP_GATEWAY_ENABLE_MD"),
        "EnableTD": env_enabled("ATP_GATEWAY_ENABLE_TD"),
        "ATP_PROXY_HOST": os.getenv("ATP_PROXY_HOST", "127.0.0.1"),
        "ATP_PROXY_PUB_PORT": env_int("ATP_PROXY_PUB_PORT", 5585),
        "ATP_PROXY_REP_PORT": env_int("ATP_PROXY_REP_PORT", 5586),
        "ATP_PROXY_CLIENT_ID": os.getenv(
            "ATP_PROXY_CLIENT_ID",
            "multi-market-engine",
        ),
        "ATP_PROXY_STRATEGY_ID": os.getenv(
            "ATP_PROXY_STRATEGY_ID",
            "default",
        ),
        "ATP_PROXY_SUBSCRIPTION_STRATEGY_ID": os.getenv(
            "ATP_PROXY_SUBSCRIPTION_STRATEGY_ID",
            "market-data",
        ),
        "ATP_PROXY_DEFAULT_EXCHANGE": os.getenv(
            "ATP_PROXY_DEFAULT_EXCHANGE",
            "",
        ),
        "ATP_PROXY_COMMAND_TIMEOUT_MS": env_int(
            "ATP_PROXY_COMMAND_TIMEOUT_MS",
            10_000,
        ),
        "ATP_PROXY_HEARTBEAT_INTERVAL_SECONDS": env_int(
            "ATP_PROXY_HEARTBEAT_INTERVAL_SECONDS",
            10,
        ),
        "ATP_PROXY_REQUIRE_READY": env_enabled(
            "ATP_PROXY_REQUIRE_READY",
            True,
        ),
        "Symbols": list(gateway_symbols[GatewayName.ATP.value]),
        "ReconnectMaxAttempts": env_int(
            "ATP_RECONNECT_MAX_ATTEMPTS",
            reconnect_max_attempts,
        ),
    }

    ib_proxy_config = {
        "EnableMD": env_enabled("IB_PROXY_GATEWAY_ENABLE_MD"),
        "EnableTD": env_enabled("IB_PROXY_GATEWAY_ENABLE_TD"),
        "ZMQ_HOST": os.getenv("ZMQ_HOST", "127.0.0.1"),
        "ZMQ_PORT": os.getenv("ZMQ_PORT", "5555"),
        "ZMQ_REP_PORT": os.getenv("ZMQ_REP_PORT", "5556"),
        "IB_PROXY_CLIENT_ID": os.getenv(
            "IB_PROXY_CLIENT_ID",
            "multi-market-engine",
        ),
        "IB_PROXY_CONTRACT_REGISTRY_PATH": os.getenv(
            "IB_PROXY_CONTRACT_REGISTRY_PATH",
            "data/ib_proxy_contract_registry.json",
        ),
        "IB_PROXY_REFRESH_CONTRACTS_ON_START": os.getenv(
            "IB_PROXY_REFRESH_CONTRACTS_ON_START",
            "true",
        ),
        "IB_PROXY_TOPIC_MODE": os.getenv(
            "IB_PROXY_TOPIC_MODE",
            IbProxyTopicMode.CON_ID.value,
        ),
        "Symbols": list(gateway_symbols[GatewayName.IB_PROXY.value]),
        "ReconnectMaxAttempts": env_int("IB_PROXY_RECONNECT_MAX_ATTEMPTS", reconnect_max_attempts),
        "ReconnectInitialDelaySeconds": reconnect_initial_delay,
        "ReconnectMaxDelaySeconds": reconnect_max_delay,
        "IB_PROXY_HEARTBEAT_INTERVAL_SECONDS": env_int(
            "IB_PROXY_HEARTBEAT_INTERVAL_SECONDS",
            10,
        ),
    }

    tap_config = {
        "EnableMD": env_enabled("TAP_GATEWAY_ENABLE_MD"),
        "EnableTD": env_enabled("TAP_GATEWAY_ENABLE_TD"),
        "ZMQ_HOST": os.getenv("TAP_PROXY_HOST", "127.0.0.1"),
        "ZMQ_PUB_PORT": env_int("TAP_PROXY_PUB_PORT", 5575),
        "ZMQ_REP_PORT": env_int("TAP_PROXY_REP_PORT", 5576),
        "ClientID": os.getenv("TAP_PROXY_CLIENT_ID", "multi-market-engine"),
        "StrategyID": os.getenv("TAP_PROXY_STRATEGY_ID", "default"),
        "CommandTimeoutMs": env_int("TAP_PROXY_COMMAND_TIMEOUT_MS", 10_000),
        "HeartbeatIntervalSeconds": env_int(
            "TAP_PROXY_HEARTBEAT_INTERVAL_SECONDS",
            10,
        ),
        "Symbols": list(gateway_symbols[GatewayName.TAP.value]),
        "ReconnectMaxAttempts": env_int("TAP_RECONNECT_MAX_ATTEMPTS", reconnect_max_attempts),
        "ReconnectInitialDelaySeconds": reconnect_initial_delay,
        "ReconnectMaxDelaySeconds": reconnect_max_delay,
    }

    lme_config = {
        "EnableMD": env_enabled("LME_GATEWAY_ENABLE_MD"),
        "EnableTD": env_enabled("LME_GATEWAY_ENABLE_TD", default=False),
        "ZMQ_HOST": os.getenv("LME_PROXY_HOST", "116.239.24.112"),
        "ZMQ_PUB_PORT": env_int("LME_PROXY_PUB_PORT", 25586),
        "ZMQ_REP_PORT": env_int("LME_PROXY_REP_PORT", 25585),
        "ClientID": os.getenv("LME_PROXY_CLIENT_ID", "multi-market-engine"),
        "StrategyID": os.getenv("LME_PROXY_STRATEGY_ID", "default"),
        "CommandTimeoutMs": env_int("LME_PROXY_COMMAND_TIMEOUT_MS", 10_000),
        "HeartbeatIntervalSeconds": env_int(
            "LME_PROXY_HEARTBEAT_INTERVAL_SECONDS",
            10,
        ),
        "Symbols": list(gateway_symbols[GatewayName.LME.value]),
        "ReconnectMaxAttempts": env_int("LME_RECONNECT_MAX_ATTEMPTS", reconnect_max_attempts),
        "ReconnectInitialDelaySeconds": reconnect_initial_delay,
        "ReconnectMaxDelaySeconds": reconnect_max_delay,
    }
    # 3. 初始化引擎
    engine = TradingEngine(strategies_dir="src/strategies/impl")

    # 4. 初始化 Gateways
    enabled_gateways = {
        GatewayName.ATP.value: env_enabled("ENABLE_ATP"),
        GatewayName.CTP.value: env_enabled("ENABLE_CTP"),
        GatewayName.RH_CN.value: env_enabled("ENABLE_RH_CN"),
        GatewayName.RH_GLOBAL.value: env_enabled("ENABLE_RH_GLOBAL"),
        GatewayName.IB_PROXY.value: env_enabled("ENABLE_IB_PROXY"),
        GatewayName.TAP.value: env_enabled("ENABLE_TAP"),
        GatewayName.LME.value: env_enabled("ENABLE_LME"),
    }

    def should_initialize_gateway(gateway_name: str) -> bool:
        name = gateway_name.strip().upper()
        if name not in enabled_gateways:
            message = f"Unknown gateway: {name}"
            ENGINE_LOGGER.error(message)
            raise ValueError(message)

        is_required = any((
            bool(gateway_symbols.get(name)),
            name in td_gateways,
            name in account_only_gateways,
            name in position_only_gateways,
        ))
        return enabled_gateways[name] and is_required

    for strategy, symbol, role, gateway, native_symbol in route_requirements:
        if gateway not in enabled_gateways:
            message = (
                "symbols config invalid: "
                f"strategy={strategy} symbol={symbol} field={role}.gateway "
                f"gateway={gateway} native_symbol={native_symbol} is unsupported"
            )
            ENGINE_LOGGER.error(message)
            raise ValueError(message)
        if not enabled_gateways[gateway]:
            message = (
                "symbols config invalid: "
                f"strategy={strategy} symbol={symbol} field={role}.gateway "
                f"gateway={gateway} native_symbol={native_symbol} is disabled "
                f"by ENABLE_{gateway}"
            )
            ENGINE_LOGGER.error(message)
            raise ValueError(message)

    # ATP Proxy
    if should_initialize_gateway(GatewayName.ATP.value):
        ENGINE_LOGGER.info("正在初始化 ATP Proxy 接口...")
        atp_gateway = AtpProxyGateway(engine, atp_proxy_config)
        if not atp_gateway.connect():
            ENGINE_LOGGER.error(
                "无法连接到 ATP Proxy，请检查 atp-proxy 是否已就绪"
            )
            return 1
        engine.add_gateway(GatewayName.ATP, atp_gateway)
        ENGINE_LOGGER.info("ATP Proxy 接口连接成功")
    elif not enabled_gateways[GatewayName.ATP.value]:
        ENGINE_LOGGER.info("ATP Proxy 接口已通过 ENABLE_ATP 禁用")

    # CTP
    if should_initialize_gateway(GatewayName.CTP.value):
        ENGINE_LOGGER.info("正在初始化 CTP Proxy 接口...")
        ctp_gateway = CtpGateway(engine, ctp_config)
        if not ctp_gateway.connect(timeout=DEFAULT_GATEWAY_TIMEOUT_SECONDS):
            ENGINE_LOGGER.error("无法连接到 CTP ZMQ Proxy，请检查 Proxy 是否启动")
            return 1
        else:
            engine.add_gateway(GatewayName.CTP, ctp_gateway)
            ENGINE_LOGGER.info("CTP Proxy 接口连接成功")
    elif not enabled_gateways[GatewayName.CTP.value]:
        ENGINE_LOGGER.info("CTP 接口已通过 ENABLE_CTP 禁用")

    # RH domestic/global instances share one implementation but have separate
    # identities, endpoints, sessions, accounts, and routing keys.
    for gateway_name, _default_pub_port, _default_rep_port in RH_GATEWAY_SPECS:
        name = gateway_name.value
        if should_initialize_gateway(name):
            ENGINE_LOGGER.info(f"正在初始化 {name} Proxy 接口...")
            rh_gateway = RhGateway(
                engine,
                rh_configs[gateway_name],
                gateway_name=name,
            )
            if not rh_gateway.connect(timeout=DEFAULT_GATEWAY_TIMEOUT_SECONDS):
                ENGINE_LOGGER.error(
                    f"无法连接到 {name} ZMQ Proxy，请检查对应 rh-proxy 是否启动"
                )
                return 1
            engine.add_gateway(gateway_name, rh_gateway)
            ENGINE_LOGGER.info(f"{name} Proxy 接口连接成功")
        elif not enabled_gateways[name]:
            ENGINE_LOGGER.info(f"{name} 接口已通过 ENABLE_{name} 禁用")

    # IB Proxy
    if should_initialize_gateway(GatewayName.IB_PROXY.value):
        ENGINE_LOGGER.info("正在初始化 IB Proxy 接口...")
        ib_proxy_gateway = IbProxyGateway(engine, ib_proxy_config)
        if not ib_proxy_gateway.connect():
            ENGINE_LOGGER.error("无法连接到 IB ZMQ Proxy，请检查 Proxy 是否启动")
            return 1
        else:
            engine.add_gateway(GatewayName.IB_PROXY, ib_proxy_gateway)
            ENGINE_LOGGER.info("IB Proxy 接口连接成功")
    elif not enabled_gateways[GatewayName.IB_PROXY.value]:
        ENGINE_LOGGER.info("IB Proxy 接口已通过 ENABLE_IB_PROXY 禁用")

    # TAP
    if should_initialize_gateway(GatewayName.TAP.value):
        ENGINE_LOGGER.info("正在初始化 TAP Proxy 接口...")
        tap_gateway = TapGateway(engine)
        if not tap_gateway.connect(
            tap_config,
            timeout=DEFAULT_GATEWAY_TIMEOUT_SECONDS,
        ):
            ENGINE_LOGGER.error("无法连接到 TAP ZMQ Proxy，请检查 Proxy 是否启动")
            return 1
        else:
            engine.add_gateway(GatewayName.TAP, tap_gateway)
            ENGINE_LOGGER.info("TAP Proxy 接口连接成功")
    elif not enabled_gateways[GatewayName.TAP.value]:
        ENGINE_LOGGER.info("TAP 接口已通过 ENABLE_TAP 禁用")

    # LME Proxy (market data only)
    if should_initialize_gateway(GatewayName.LME.value):
        ENGINE_LOGGER.info("正在初始化 LME Proxy 接口...")
        lme_gateway = LmeGateway(engine)
        if not lme_gateway.connect(
            lme_config,
            timeout=DEFAULT_GATEWAY_TIMEOUT_SECONDS,
        ):
            ENGINE_LOGGER.error("无法连接到 LME ZMQ Proxy，请检查 Proxy 是否启动")
            return 1
        engine.add_gateway(GatewayName.LME, lme_gateway)
        ENGINE_LOGGER.info("LME Proxy 接口连接成功")
    elif not enabled_gateways[GatewayName.LME.value]:
        ENGINE_LOGGER.info("LME 接口已通过 ENABLE_LME 禁用")

    # 5. 启动引擎（传入策略配置）
    if not engine.gateways:
        ENGINE_LOGGER.error("没有可用的 Gateway，引擎退出")
        return 1

    engine.start(config_ini)

    ENGINE_LOGGER.info("--- 交易引擎已启动，按 Ctrl+C 退出 ---")

    shutdown_event = threading.Event()

    def request_shutdown(signum, _frame):
        signal_name = signal.Signals(signum).name
        ENGINE_LOGGER.info(f"收到 {signal_name}，准备停止交易引擎...")
        shutdown_event.set()

    signal.signal(signal.SIGTERM, request_shutdown)
    signal.signal(signal.SIGINT, request_shutdown)

    try:
        while not shutdown_event.wait(timeout=1):
            if engine.exit_code:
                ENGINE_LOGGER.error(f"交易引擎致命错误退出: {engine.fatal_error}")
                return engine.exit_code
            if engine.startup_failed:
                ENGINE_LOGGER.error(f"交易引擎启动失败: {engine.startup_error}")
                return 1
            if not engine.active and not engine.all_synced:
                ENGINE_LOGGER.error("交易引擎启动失败: engine stopped before startup completed")
                return 1
            pass
    finally:
        engine.stop()
        ENGINE_LOGGER.info("已退出")
    return 0

if __name__ == "__main__":
    args = parse_args()
    raise SystemExit(run(args.config))
