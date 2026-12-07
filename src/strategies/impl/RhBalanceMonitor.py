import os
from typing import Any, Dict, Optional

from src.models import AccountData, GatewayName
from src.strategies.impl import BalanceMonitor as balance_monitor_module


class RhBalanceMonitor(balance_monitor_module.BalanceMonitor):
    """Independent balance monitor for the RH_CN + TAP account pair."""

    CONFIG_PATH = os.path.join("output", "RhBalanceMonitor", "config.json")
    OUTPUT_DIR = os.path.join("output", "RhBalanceMonitor")
    LATEST_SUCCESS_PATH = os.path.join(OUTPUT_DIR, "latest_success.json")
    STATUS_PATH = os.path.join(OUTPUT_DIR, "status.json")
    MANUAL_INPUTS_PATH = os.path.join(OUTPUT_DIR, "manual_inputs.json")
    SUPPORTED_GATEWAYS = {
        GatewayName.RH_CN.value,
        GatewayName.TAP.value,
    }
    DEFAULT_USD_GATEWAYS = {GatewayName.TAP.value}

    def _refresh_gateway(self, gateway: str) -> None:
        if gateway == GatewayName.TAP.value:
            self._refresh_tap_fund()
            return
        super()._refresh_gateway(gateway)

    def _refresh_tap_fund(self) -> None:
        data = self.query_fund(
            GatewayName.TAP.value,
            force_refresh=self.force_refresh,
            max_age_ms=self._query_max_age_ms(),
        )
        account = self._account_from_tap_funds(data)
        if account is None:
            self.logger.error(
                f"{self.log_prefix} TAP qry_fund did not return usable fund rows"
            )
            return
        self.on_account(account)

    def _account_from_tap_funds(self, data: Any) -> Optional[AccountData]:
        if not isinstance(data, dict):
            return None
        funds = data.get("funds") or []
        if not isinstance(funds, list) or not funds:
            return None
        balance = 0.0
        available = 0.0
        frozen_total = 0.0
        has_frozen = False
        for row in funds:
            if not isinstance(row, dict):
                continue
            rate = self._trade_rate(row)
            equity = self._optional_number(row.get("equity"))
            if equity is None:
                equity = self._optional_number(row.get("market_equity")) or 0.0
            row_available = self._optional_number(row.get("available")) or 0.0
            balance += equity * rate
            available += row_available * rate
            frozen_margin = self._optional_number(row.get("frozen_margin"))
            if frozen_margin is not None:
                frozen_total += frozen_margin * rate
                has_frozen = True
        if not any(
            isinstance(row, dict)
            and (
                row.get("equity") is not None
                or row.get("market_equity") is not None
                or row.get("available") is not None
                or row.get("frozen_margin") is not None
            )
            for row in funds
        ):
            return None
        account_id = str(data.get("account_id") or "")
        frozen = frozen_total if has_frozen else max(balance - available, 0.0)
        self.logger.info(
            f"{self.log_prefix} TAP qry_fund totals currency=USD "
            f"equity={balance:.4f} available={available:.4f} rows={len(funds)}"
        )
        return AccountData(
            account_id=account_id,
            balance=balance,
            frozen=frozen,
            available=available,
            gateway_name=GatewayName.TAP.value,
            currency="USD",
        )

    @staticmethod
    def _trade_rate(row: Dict[str, Any]) -> float:
        rate = RhBalanceMonitor._optional_number(row.get("trade_rate"))
        if rate is None or rate == 0:
            return 1.0
        return rate

    @staticmethod
    def _optional_number(value: Any) -> Optional[float]:
        if value is None or value == "":
            return None
        try:
            parsed = float(value)
        except (TypeError, ValueError):
            return None
        return parsed

    def _build_success_snapshot(self, now):
        with self._condition:
            accounts = dict(self._accounts)

        manual_inputs = self._load_manual_inputs()
        usd_cnh = float(manual_inputs["usd_cnh"])
        yesterday_balance = float(manual_inputs["yesterday_balance_rmb"])
        account_rows = {}
        rmb_balance = 0.0
        usd_balance = 0.0

        for gateway in self.monitor_gateways:
            account = accounts[gateway]
            raw_currency = str(account.currency or "").upper()
            if not raw_currency:
                raw_currency = (
                    "USD" if gateway in self.DEFAULT_USD_GATEWAYS else "RMB"
                )
            if gateway == GatewayName.TAP.value:
                currency = "USD"
            elif raw_currency in {"CNY", "CNH", "RMB"}:
                currency = "RMB"
            else:
                currency = raw_currency
            total = float(account.balance)
            available = float(account.available)
            risk = 1 - available / total if total else None
            account_rows[gateway] = {
                "gateway": gateway,
                "account_id": account.account_id,
                "currency": currency,
                "total_assets": round(total, 4),
                "available_funds": round(available, 4),
                "risk_ratio": round(risk, 6) if risk is not None else None,
                "risk_formula": "1 - Available / Total",
            }
            if currency == "RMB":
                rmb_balance += total
            elif currency == "USD":
                usd_balance += total
            else:
                raise ValueError(
                    f"{self.log_prefix} Unsupported account currency: {currency}"
                )

        current_total = rmb_balance + usd_balance * usd_cnh
        pnl = current_total - yesterday_balance
        sample_id = now.strftime("%Y%m%d-%H%M%S")
        return {
            "sample_id": sample_id,
            "timestamp_ms": int(now.timestamp() * 1000),
            "time": now.isoformat(timespec="seconds"),
            "timezone": "Asia/Shanghai",
            "complete": True,
            "manual_inputs": {
                "usd_cnh": usd_cnh,
                "yesterday_balance_rmb": yesterday_balance,
            },
            "accounts": account_rows,
            "current_total_balance_rmb": round(current_total, 4),
            "current_total_formula": "RMB accounts + USD accounts * USD.CNH",
            "pnl_rmb": round(pnl, 4),
            "pnl_formula": "Current - Yesterday",
        }