import os

from src.models import GatewayName
from src.strategies.impl import BalanceMonitor as balance_monitor_module


class CtpTapBalanceMonitor(balance_monitor_module.BalanceMonitor):
    """Independent balance monitor for the CTP + TAP account pair."""

    CONFIG_PATH = os.path.join("output", "CtpTapBalanceMonitor", "config.json")
    OUTPUT_DIR = os.path.join("output", "CtpTapBalanceMonitor")
    LATEST_SUCCESS_PATH = os.path.join(OUTPUT_DIR, "latest_success.json")
    STATUS_PATH = os.path.join(OUTPUT_DIR, "status.json")
    MANUAL_INPUTS_PATH = os.path.join(OUTPUT_DIR, "manual_inputs.json")
    SUPPORTED_GATEWAYS = (
        balance_monitor_module.BalanceMonitor.SUPPORTED_GATEWAYS
        | {GatewayName.TAP.value}
    )
    DEFAULT_USD_GATEWAYS = (
        balance_monitor_module.BalanceMonitor.DEFAULT_USD_GATEWAYS
        | {GatewayName.TAP.value}
    )
