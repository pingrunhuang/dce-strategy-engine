import json
import os
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, Iterable, List, Optional

from src.constants import IbProxyTopic, IbSecurityType


class IbProxyContractRegistry:
    def __init__(self, path: str, logger=None, provider: str = "IB"):
        self.path = Path(path)
        self.logger = logger
        self.provider = provider
        self.contracts: Dict[str, Dict[str, Any]] = {}
        self.aliases: Dict[str, str] = {}

    def load(self) -> None:
        if not self.path.exists():
            self._log("info", f"IB Proxy contract registry not found: {self.path}")
            return

        try:
            payload = json.loads(self.path.read_text(encoding="utf-8"))
            self.contracts = payload.get("contracts", {}) or {}
            self.aliases = payload.get("aliases", {}) or {}
            self._rebuild_aliases()
            self._log(
                "info",
                f"Loaded IB Proxy contract registry: path={self.path}, contracts={len(self.contracts)}"
            )
        except Exception as exc:
            self.contracts = {}
            self.aliases = {}
            self._log("error", f"Failed to load IB Proxy contract registry {self.path}: {exc}")

    def save(self) -> None:
        try:
            self.path.parent.mkdir(parents=True, exist_ok=True)
            payload = {
                "provider": self.provider,
                "updated_at": datetime.now(timezone.utc).isoformat(),
                "contracts": self.contracts,
                "aliases": self.aliases,
            }
            tmp_path = self.path.with_suffix(self.path.suffix + ".tmp")
            tmp_path.write_text(json.dumps(payload, indent=2, sort_keys=True), encoding="utf-8")
            os.replace(tmp_path, self.path)
            self._log(
                "info",
                f"Saved IB Proxy contract registry: path={self.path}, contracts={len(self.contracts)}"
            )
        except Exception as exc:
            self._log("error", f"Failed to save IB Proxy contract registry {self.path}: {exc}")

    def update_contracts(
        self,
        contracts: Iterable[Dict[str, Any]],
        requested_symbols: Optional[List[str]] = None,
        save: bool = True,
    ) -> List[Dict[str, Any]]:
        updated = []
        requests = requested_symbols or []
        for index, contract in enumerate(contracts):
            request_symbol = contract.get("request_symbol")
            if not request_symbol and index < len(requests):
                request_symbol = requests[index]

            metadata = self._metadata_from_contract(contract, request_symbol)
            symbol_key = metadata.get("symbol_key")
            if not symbol_key:
                self._log("warning", f"Skipping IB Proxy contract without symbol_key: {contract}")
                continue

            self.contracts[symbol_key] = metadata
            for alias in metadata.get("aliases", []):
                self.aliases[alias] = symbol_key

            updated.append(metadata)
            self._log(
                "info",
                "Registered IB Proxy contract: "
                f"request_symbol={metadata.get('request_symbol')}, "
                f"symbol_key={symbol_key}, conId={metadata.get('conId')}, "
                f"topic={metadata.get('topic')}"
            )

        if updated and save:
            self.save()
        return updated

    def register_runtime_contract(
        self,
        contract: Dict[str, Any],
        topic: str = "",
    ) -> Optional[Dict[str, Any]]:
        if not contract:
            return None

        payload = dict(contract)
        if topic and not payload.get("topic"):
            payload["topic"] = topic

        metadata = self._metadata_from_contract(payload, payload.get("request_symbol"))
        symbol_key = metadata.get("symbol_key")
        if not symbol_key:
            return None

        self.contracts[symbol_key] = metadata
        for alias in metadata.get("aliases", []):
            self.aliases[alias] = symbol_key
        return metadata

    def lookup(self, value: Any) -> Optional[Dict[str, Any]]:
        if value in (None, ""):
            return None

        key = str(value)
        symbol_key = self.aliases.get(key, key)
        metadata = self.contracts.get(symbol_key)
        if metadata:
            return metadata

        normalized = self.symbol_key_from_request(key)
        if normalized:
            return self.contracts.get(self.aliases.get(normalized, normalized))
        return None

    def lookup_by_topic(self, topic: str) -> Optional[Dict[str, Any]]:
        return self.lookup(topic)

    def lookup_by_con_id(self, con_id: Any) -> Optional[Dict[str, Any]]:
        return self.lookup(str(con_id))

    def _metadata_from_contract(
        self,
        contract: Dict[str, Any],
        request_symbol: Optional[str] = None,
    ) -> Dict[str, Any]:
        con_id = self._safe_con_id(contract.get("conId") or contract.get("con_id"))
        request_symbol = request_symbol or contract.get("request_symbol") or ""
        request_key = self.symbol_key_from_request(request_symbol)
        contract_key = self.symbol_key_from_contract(contract)
        symbol_key = contract.get("symbol_key") or request_key or contract_key

        topic = contract.get("topic")
        if not topic and con_id:
            topic = f"{IbProxyTopic.MARKET_DATA.value}IB.{con_id}"

        metadata = dict(contract)
        metadata.update({
            "request_symbol": request_symbol,
            "symbol_key": symbol_key,
            "ib_symbol_key": contract_key,
            "topic": topic,
            "conId": con_id,
            "secType": contract.get("secType") or contract.get("sec_type", ""),
            "symbol": contract.get("symbol", ""),
            "currency": contract.get("currency", ""),
            "exchange": contract.get("exchange", ""),
            "lastTradeDateOrContractMonth": (
                contract.get("lastTradeDateOrContractMonth")
                or contract.get("expiry", "")
            ),
            "multiplier": contract.get("multiplier", ""),
            "tradingClass": contract.get("tradingClass") or contract.get("trading_class", ""),
            "localSymbol": contract.get("localSymbol") or contract.get("local_symbol", ""),
        })

        metadata["aliases"] = self._aliases_for(metadata, request_key, contract_key)
        return metadata

    def _aliases_for(
        self,
        metadata: Dict[str, Any],
        request_key: str = "",
        contract_key: str = "",
    ) -> List[str]:
        aliases = [
            metadata.get("request_symbol", ""),
            metadata.get("symbol_key", ""),
            metadata.get("ib_symbol_key", ""),
            request_key,
            contract_key,
            metadata.get("topic", ""),
        ]
        con_id = metadata.get("conId")
        if con_id:
            aliases.append(str(con_id))

        return [alias for alias in dict.fromkeys(aliases) if alias]

    def _rebuild_aliases(self) -> None:
        self.aliases = {}
        for symbol_key, metadata in self.contracts.items():
            metadata["symbol_key"] = metadata.get("symbol_key") or symbol_key
            metadata["aliases"] = self._aliases_for(
                metadata,
                self.symbol_key_from_request(metadata.get("request_symbol", "")),
                metadata.get("ib_symbol_key", ""),
            )
            for alias in metadata["aliases"]:
                self.aliases[alias] = metadata["symbol_key"]

    def symbol_key_from_contract(self, contract: Dict[str, Any]) -> str:
        sec_type = contract.get("secType") or contract.get("sec_type", "")
        symbol = contract.get("symbol", "")
        currency = contract.get("currency", "")
        exchange = contract.get("exchange", "")
        if not (sec_type and symbol and currency and exchange):
            return symbol

        if sec_type == IbSecurityType.FUTURE.value:
            expiry = contract.get("lastTradeDateOrContractMonth") or contract.get("expiry", "")
            expiry = str(expiry)[:6] if expiry else ""
            multiplier = contract.get("multiplier", "")
            trading_class = contract.get("tradingClass") or contract.get("trading_class", "")
            return ".".join(part for part in [
                sec_type, symbol, currency, exchange, expiry, str(multiplier), trading_class
            ] if part)

        return f"{sec_type}.{symbol}.{currency}.{exchange}"

    def symbol_key_from_request(self, symbol: str) -> str:
        if not symbol:
            return ""

        if symbol.startswith("FX:"):
            pair = symbol[3:]
            return (
                f"{IbSecurityType.CASH.value}."
                f"{pair[:3]}.{pair[3:]}.IDEALPRO"
            )

        if symbol.startswith("CRYPTO:"):
            return (
                f"{IbSecurityType.CRYPTO.value}."
                f"{symbol[7:]}.USD.PAXOS"
            )

        colon_parts = symbol.split(":")
        if symbol.startswith("FUT:") and len(colon_parts) >= 4:
            parts = colon_parts[1:]
            multiplier = parts[3] if len(parts) > 3 else ""
            trading_class = parts[4] if len(parts) > 4 else ""
            return ".".join(part for part in [
                IbSecurityType.FUTURE.value,
                parts[0],
                "USD",
                parts[2],
                parts[1],
                multiplier,
                trading_class,
            ] if part)

        if len(colon_parts) >= 3:
            multiplier = colon_parts[3] if len(colon_parts) > 3 else ""
            trading_class = colon_parts[4] if len(colon_parts) > 4 else ""
            return ".".join(part for part in [
                IbSecurityType.FUTURE.value,
                colon_parts[0],
                "USD",
                colon_parts[2],
                colon_parts[1],
                multiplier,
                trading_class,
            ] if part)

        dot_parts = symbol.split(".")
        if (
            len(dot_parts) >= 5
            and dot_parts[0].upper() == IbSecurityType.FUTURE.value
        ):
            optional = self._parse_optional_values(dot_parts[5:])
            multiplier = optional.get("multiplier", "")
            trading_class = optional.get("trading_class", "")
            return ".".join(part for part in [
                IbSecurityType.FUTURE.value,
                dot_parts[1],
                dot_parts[2],
                dot_parts[3],
                dot_parts[4],
                multiplier,
                trading_class,
            ] if part)

        if len(dot_parts) >= 4:
            return symbol

        return f"{IbSecurityType.STOCK.value}.{symbol}.USD.SMART"

    def _parse_optional_values(self, values: List[str]) -> Dict[str, str]:
        parsed: Dict[str, str] = {}
        positional = []
        for value in values:
            if "=" in value:
                key, raw_value = value.split("=", 1)
                if key == "tradingClass":
                    key = "trading_class"
                elif key == "localSymbol":
                    key = "local_symbol"
                parsed[key] = raw_value
            else:
                positional.append(value)

        if positional:
            parsed["multiplier"] = positional[0]
        if len(positional) > 1:
            parsed["trading_class"] = positional[1]
        return parsed

    def _safe_con_id(self, value: Any) -> int:
        try:
            return int(value or 0)
        except (TypeError, ValueError):
            return 0

    def _log(self, level: str, message: str) -> None:
        if not self.logger:
            return
        getattr(self.logger, level)(message)
