from __future__ import annotations

from typing import Any, Dict, Optional

from src.engine import TradingEngine
from src.gateways.ctp import CtpGateway
from src.models import GatewayName


class RhGateway(CtpGateway):
    """Engine adapter for the independent RH market-data/trading proxy."""

    def __init__(
        self,
        engine: TradingEngine,
        config: Optional[Dict[str, Any]] = None,
        gateway_name: str = GatewayName.RH_CN.value,
    ) -> None:
        if gateway_name not in {
            GatewayName.RH_CN.value,
            GatewayName.RH_GLOBAL.value,
        }:
            raise ValueError(
                "RH gateway_name must be RH_CN or RH_GLOBAL"
            )
        super().__init__(engine, config, gateway_name=gateway_name)
        default_pub_port, default_rep_port = {
            GatewayName.RH_CN.value: (5595, 5596),
            GatewayName.RH_GLOBAL.value: (5605, 5606),
        }[gateway_name]
        if config is None or "ZMQ_PUB_PORT" not in config:
            self.pub_port = default_pub_port
        if config is None or "ZMQ_REP_PORT" not in config:
            self.rep_port = default_rep_port

    def _require_proxy_ready(self) -> Dict[str, Any]:
        data = super()._require_proxy_ready()
        reported_gateway = str(data.get("gateway_name") or "").upper()
        if reported_gateway != self.gateway_name:
            raise RuntimeError(
                "RH Proxy identity mismatch: "
                f"expected={self.gateway_name} "
                f"reported={reported_gateway or '<empty>'}"
            )
        return data
