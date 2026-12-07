import json
import math
import os
import threading
import time
import uuid
from datetime import datetime, timezone, timedelta
from typing import Any, Dict, List, Optional

from src.models import AccountData, GatewayName, TickData
from src.strategies.base_strategy import BaseStrategy


BEIJING_TZ = timezone(timedelta(hours=8))


class BalanceMonitor(BaseStrategy):
    """Monitor account balance, available funds, risk, and PnL."""

    CONFIG_PATH = os.path.join("output", "BalanceMonitor", "config.json")
    OUTPUT_DIR = os.path.join("output", "BalanceMonitor")
    LATEST_SUCCESS_PATH = os.path.join(OUTPUT_DIR, "latest_success.json")
    STATUS_PATH = os.path.join(OUTPUT_DIR, "status.json")
    MANUAL_INPUTS_PATH = os.path.join(OUTPUT_DIR, "manual_inputs.json")
    SUPPORTED_GATEWAYS = {
        GatewayName.CTP.value,
        GatewayName.RH_CN.value,
        GatewayName.RH_GLOBAL.value,
        GatewayName.IB_PROXY.value,
        GatewayName.ATP.value
    }
    DEFAULT_USD_GATEWAYS = {
        GatewayName.RH_GLOBAL.value,
        GatewayName.IB_PROXY.value,
    }

    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self.config = self._load_config()
        self.monitor_gateways = self._parse_gateways(self.config)
        self.interval_seconds = self._positive_float(
            self.config.get("interval_seconds", 60),
            "interval_seconds",
        )
        self.response_timeout_seconds = self._positive_float(
            self.config.get("response_timeout_seconds", 5),
            "response_timeout_seconds",
        )
        self.force_refresh = self._as_bool(
            self.config.get("force_refresh", False),
            "force_refresh",
        )
        self.max_age_seconds = self._optional_positive_float(
            self.config.get("max_age_seconds"),
            "max_age_seconds",
        )
        self._accounts: Dict[str, AccountData] = {}
        self._account_versions: Dict[str, int] = {}
        self._condition = threading.Condition()
        self._sample_lock = threading.Lock()
        self._stop_event = threading.Event()
        self._worker: Optional[threading.Thread] = None
        self._last_run = 0.0

    @property
    def log_prefix(self) -> str:
        return f"[{self.strategy_name}]"

    def load_positions(self) -> None:
        return

    def save_positions(self) -> None:
        return

    def gateways(self) -> List[str]:
        return list(self.monitor_gateways)

    def on_init(self) -> None:
        os.makedirs(self.OUTPUT_DIR, exist_ok=True)
        missing = [
            gateway
            for gateway in self.monitor_gateways
            if gateway not in self.engine.gateways
        ]
        if missing:
            raise RuntimeError(
                f"{self.log_prefix} Configured gateways are not connected: {missing}"
            )
        self._ensure_manual_inputs_file()
        self.logger.info(
            f"{self.log_prefix} Initialized gateways={self.monitor_gateways}, "
            f"interval_seconds={self.interval_seconds}, "
            f"response_timeout_seconds={self.response_timeout_seconds}, "
            f"force_refresh={self.force_refresh}, "
            f"max_age_seconds={self.max_age_seconds}"
        )

    def on_start(self) -> None:
        super().on_start()
        self._worker = threading.Thread(
            target=self._run_sampler,
            name=f"{self.strategy_name}Sampler",
            daemon=True,
        )
        self._worker.start()

    def on_stop(self) -> None:
        self._stop_event.set()
        if self._worker and self._worker.is_alive():
            self._worker.join(timeout=self.response_timeout_seconds + 1)
        super().on_stop()

    def on_tick(self, tick: TickData) -> None:
        return

    def on_account(self, account: AccountData) -> None:
        gateway = str(account.gateway_name).upper()
        if gateway not in self.monitor_gateways:
            return
        if not math.isfinite(float(account.balance)):
            self.logger.error(
                f"{self.log_prefix} Non-finite balance from {gateway}, skipping"
            )
            return
        if not math.isfinite(float(account.available)):
            self.logger.error(
                f"{self.log_prefix} Non-finite available funds from {gateway}, skipping"
            )
            return
        with self._condition:
            self._accounts[gateway] = account
            self._account_versions[gateway] = self._account_versions.get(gateway, 0) + 1
            self._condition.notify_all()

    def _run_sampler(self) -> None:
        self.logger.info(f"{self.log_prefix} Sampler thread started")
        while not self._stop_event.wait(min(self.interval_seconds, 1.0)):
            try:
                now = time.monotonic()
                if now - self._last_run >= self.interval_seconds:
                    self._sample(refresh=True)
                    self._last_run = now
            except Exception as exc:
                self.logger.exception(
                    f"{self.log_prefix} Sampler thread encountered an error: {exc}"
                )
                time.sleep(1.0)

    def _sample(self, refresh: bool = True) -> bool:
        with self._sample_lock:
            versions = dict(self._account_versions)
            now = self._beijing_now()
            if refresh:
                for gateway in self.monitor_gateways:
                    self._refresh_gateway(gateway)
                self._wait_for_refresh(versions)

            completed = [
                gateway
                for gateway in self.monitor_gateways
                if self._account_versions.get(gateway, 0) > versions.get(gateway, 0)
            ]
            failed = [
                gateway
                for gateway in self.monitor_gateways
                if gateway not in completed
            ]
            complete = not failed

            if complete:
                snapshot = self._build_success_snapshot(now)
                self._write_latest_success(snapshot)

            self._write_status(now, complete, completed, failed)
            return complete

    def _refresh_gateway(self, gateway: str) -> None:
        self.query_account(
            gateway,
            force_refresh=self.force_refresh,
            max_age_ms=self._query_max_age_ms(),
        )

    def _query_max_age_ms(self) -> Optional[int]:
        if self.force_refresh or self.max_age_seconds is None:
            return None
        return int(self.max_age_seconds * 1000)

    def _wait_for_refresh(self, versions: Dict[str, int]) -> None:
        deadline = time.monotonic() + self.response_timeout_seconds
        with self._condition:
            while True:
                pending = [
                    gateway
                    for gateway in self.monitor_gateways
                    if self._account_versions.get(gateway, 0)
                    <= versions.get(gateway, 0)
                ]
                if not pending:
                    return
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    self.logger.error(
                        f"{self.log_prefix} Account refresh timed out for: {pending}"
                    )
                    return
                self._condition.wait(remaining)

    def _build_success_snapshot(self, now: datetime) -> Dict[str, Any]:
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
            currency = "RMB" if raw_currency in {"CNY", "CNH", "RMB"} else raw_currency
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

    def _write_latest_success(self, snapshot: Dict[str, Any]) -> None:
        self._atomic_write(self.LATEST_SUCCESS_PATH, snapshot)
        history_path = os.path.join(
            self.OUTPUT_DIR,
            f"balance_dashboard_history_{snapshot['sample_id'][:8]}.json",
        )
        history = self._read_json(history_path, [])
        if not isinstance(history, list):
            history = []
        history.append(snapshot)
        self._atomic_write(history_path, history)
        self.logger.info(
            f"{self.log_prefix} Balance snapshot updated: sample_id={snapshot['sample_id']}"
        )

    def _write_status(
        self,
        now: datetime,
        complete: bool,
        succeeded_gateways: List[str],
        failed_gateways: List[str],
    ) -> None:
        latest_success = self._read_json(self.LATEST_SUCCESS_PATH, {})
        last_success_time = (
            now.isoformat(timespec="seconds")
            if complete
            else latest_success.get("time")
        )
        if complete:
            message = "Balance snapshot updated."
        elif succeeded_gateways:
            message = (
                "Balance snapshot not updated because "
                f"{', '.join(failed_gateways)} did not finish."
            )
        else:
            message = "Balance snapshot not updated because no gateway finished."

        status = {
            "last_attempt_time": now.isoformat(timespec="seconds"),
            "last_success_time": last_success_time,
            "timezone": "Asia/Shanghai",
            "last_attempt_complete": complete,
            "succeeded_gateways": succeeded_gateways,
            "failed_gateways": failed_gateways,
            "message": message,
        }
        self._atomic_write(self.STATUS_PATH, status)
        if not complete:
            self.logger.warning(f"{self.log_prefix} {message}")

    def _ensure_manual_inputs_file(self) -> None:
        current = self._read_json(self.MANUAL_INPUTS_PATH, None)
        if isinstance(current, dict):
            return
        usd_cnh = self.config.get("usd_cnh", 1)
        yesterday = self.config.get("yesterday_balance_rmb", 0)
        self._atomic_write(
            self.MANUAL_INPUTS_PATH,
            {
                "usd_cnh": self._positive_float(usd_cnh, "usd_cnh"),
                "yesterday_balance_rmb": self._non_negative_float(
                    yesterday,
                    "yesterday_balance_rmb",
                ),
            },
        )

    def _load_manual_inputs(self) -> Dict[str, float]:
        data = self._read_json(self.MANUAL_INPUTS_PATH, {})
        return {
            "usd_cnh": self._positive_float(data.get("usd_cnh", 1), "usd_cnh"),
            "yesterday_balance_rmb": self._non_negative_float(
                data.get("yesterday_balance_rmb", 0),
                "yesterday_balance_rmb",
            ),
        }

    def _load_config(self) -> Dict[str, Any]:
        if not os.path.isfile(self.CONFIG_PATH):
            raise FileNotFoundError(
                f"{self.log_prefix} Missing config file: {self.CONFIG_PATH}"
            )
        with open(self.CONFIG_PATH, "r", encoding="utf-8") as file:
            config = json.load(file)
        if not isinstance(config, dict):
            raise ValueError(f"{self.log_prefix} config.json must contain an object")
        return config

    def _parse_gateways(self, config: Dict[str, Any]) -> List[str]:
        raw_gateways = config.get("gateways")
        if not isinstance(raw_gateways, list) or not raw_gateways:
            raise ValueError(f"{self.log_prefix} gateways must be a non-empty array")
        gateways = list(dict.fromkeys(str(g).strip().upper() for g in raw_gateways))
        unsupported = set(gateways) - self.SUPPORTED_GATEWAYS
        if unsupported:
            raise ValueError(
                f"{self.log_prefix} Unsupported gateways: {sorted(unsupported)}"
            )
        return gateways

    def _as_bool(self, value: Any, field: str) -> bool:
        if isinstance(value, bool):
            return value
        if isinstance(value, (int, float)) and value in {0, 1}:
            return bool(value)
        if isinstance(value, str):
            normalized = value.strip().lower()
            if normalized in {"1", "true", "yes", "on"}:
                return True
            if normalized in {"0", "false", "no", "off"}:
                return False
        raise ValueError(f"{self.log_prefix} {field} must be a boolean")

    def _optional_positive_float(self, value: Any, field: str) -> Optional[float]:
        if value is None or value == "":
            return None
        return self._positive_float(value, field)

    def _positive_float(self, value: Any, field: str) -> float:
        try:
            parsed = float(value)
        except (TypeError, ValueError) as exc:
            raise ValueError(f"{self.log_prefix} {field} must be numeric") from exc
        if not math.isfinite(parsed) or parsed <= 0:
            raise ValueError(f"{self.log_prefix} {field} must be finite and > 0")
        return parsed

    def _non_negative_float(self, value: Any, field: str) -> float:
        try:
            parsed = float(value)
        except (TypeError, ValueError) as exc:
            raise ValueError(f"{self.log_prefix} {field} must be numeric") from exc
        if not math.isfinite(parsed) or parsed < 0:
            raise ValueError(f"{self.log_prefix} {field} must be finite and >= 0")
        return parsed

    @staticmethod
    def _beijing_now() -> datetime:
        return datetime.now(BEIJING_TZ)

    @staticmethod
    def _read_json(path: str, default: Any) -> Any:
        try:
            with open(path, "r", encoding="utf-8") as file:
                return json.load(file)
        except (FileNotFoundError, json.JSONDecodeError, OSError):
            return default

    @staticmethod
    def _atomic_write(path: str, data: Any) -> None:
        os.makedirs(os.path.dirname(path), exist_ok=True)
        tmp_path = f"{path}.{uuid.uuid4().hex}.tmp"
        try:
            with open(tmp_path, "w", encoding="utf-8") as file:
                json.dump(data, file, indent=2, ensure_ascii=False)
                file.write("\n")
            os.replace(tmp_path, path)
        except Exception:
            if os.path.exists(tmp_path):
                try:
                    os.remove(tmp_path)
                except OSError:
                    pass
            raise
