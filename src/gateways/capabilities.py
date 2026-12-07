from __future__ import annotations

from typing import Any, Mapping, Sequence


class GatewayCapabilityMixin:
    """Cache Proxy capabilities and reject disabled operations locally."""

    md_enabled: bool
    td_enabled: bool

    def _initialize_gateway_capabilities(
        self,
        *,
        client_md_enabled: Any = True,
        client_td_enabled: Any = True,
    ) -> None:
        self.client_md_enabled = self._capability_flag(
            client_md_enabled,
            "EnableMD",
        )
        self.client_td_enabled = self._capability_flag(
            client_td_enabled,
            "EnableTD",
        )
        self.proxy_md_enabled = True
        self.proxy_td_enabled = True
        self._refresh_effective_capabilities()
        self._gateway_capabilities_observed = False

    @staticmethod
    def _capability_flag(value: Any, field: str) -> bool:
        if isinstance(value, bool):
            return value
        normalized = str(value).strip().lower()
        if normalized in {"1", "true", "yes", "on", "y"}:
            return True
        if normalized in {"0", "false", "no", "off", "n"}:
            return False
        raise ValueError(f"Gateway capability {field}={value!r} must be boolean")

    def _configure_gateway_capabilities(
        self,
        *,
        client_md_enabled: Any,
        client_td_enabled: Any,
    ) -> None:
        self.client_md_enabled = self._capability_flag(
            client_md_enabled,
            "EnableMD",
        )
        self.client_td_enabled = self._capability_flag(
            client_td_enabled,
            "EnableTD",
        )
        self._refresh_effective_capabilities()

    def _refresh_effective_capabilities(self) -> None:
        self.md_enabled = self.client_md_enabled and self.proxy_md_enabled
        self.td_enabled = self.client_td_enabled and self.proxy_td_enabled

    def _update_proxy_capabilities(self, data: Mapping[str, Any]) -> None:
        previous = (self.md_enabled, self.td_enabled)
        for field in ("md_enabled", "td_enabled"):
            if field not in data:
                continue
            value = data[field]
            if not isinstance(value, bool):
                raise RuntimeError(
                    f"{self.gateway_name} Proxy returned invalid capability "
                    f"{field}={value!r}; expected boolean"
                )
            setattr(self, f"proxy_{field}", value)

        self._refresh_effective_capabilities()
        current = (self.md_enabled, self.td_enabled)
        if current != previous or not self._gateway_capabilities_observed:
            self.logger.info(
                f"[{self.gateway_name}] Proxy capabilities "
                f"proxy_md_enabled={self.proxy_md_enabled} "
                f"proxy_td_enabled={self.proxy_td_enabled} "
                f"client_md_enabled={self.client_md_enabled} "
                f"client_td_enabled={self.client_td_enabled} "
                f"effective_md_enabled={self.md_enabled} "
                f"effective_td_enabled={self.td_enabled}"
            )
        self._gateway_capabilities_observed = True

    def _require_td_enabled(self, action: str) -> None:
        if not self.td_enabled:
            raise RuntimeError(
                f"{self.gateway_name} Engine Gateway rejected {action} locally: "
                "td_enabled=false"
            )

    def _require_md_enabled(
        self,
        action: str,
        symbols: Sequence[str] | None = None,
    ) -> None:
        if not self.md_enabled:
            suffix = f" symbols={list(symbols)}" if symbols else ""
            raise RuntimeError(
                f"{self.gateway_name} Engine Gateway rejected {action} locally: "
                f"md_enabled=false{suffix}"
            )
