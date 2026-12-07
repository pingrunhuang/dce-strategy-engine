import json
import os
import threading
import time
import uuid
from datetime import datetime, timezone, timedelta
from typing import Any, Dict, List, Optional, Tuple

from src.models import Direction, PositionData, TickData
from src.strategies.base_strategy import BaseStrategy


BEIJING_TZ = timezone(timedelta(hours=8))


class PositionMonitor(BaseStrategy):
    """Read-only monitor that publishes complete multi-gateway position snapshots."""

    CONFIG_PATH = os.path.join("output", "PositionMonitor", "config.json")
    OUTPUT_DIR = os.path.join("output", "PositionMonitor")
    LATEST_SUCCESS_PATH = os.path.join(OUTPUT_DIR, "latest_success.json")
    STATUS_PATH = os.path.join(OUTPUT_DIR, "status.json")
    DEFAULT_INTERVAL_SECONDS = 60
    DEFAULT_RESPONSE_TIMEOUT_SECONDS = 5

    receive_all_positions = True

    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self.config = self._load_config()
        self.monitor_gateways = self._parse_gateways(self.config)
        self.interval_seconds = self._positive_float(
            self.config.get("interval_seconds", self.DEFAULT_INTERVAL_SECONDS),
            "interval_seconds",
        )
        self.response_timeout_seconds = self._positive_float(
            self.config.get(
                "response_timeout_seconds",
                self.DEFAULT_RESPONSE_TIMEOUT_SECONDS,
            ),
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
        self._condition = threading.Condition()
        self._sample_lock = threading.Lock()
        self._stop_event = threading.Event()
        self._worker: Optional[threading.Thread] = None
        self._current_sample_id: Optional[str] = None
        self._sample_positions: Dict[
            str,
            Dict[Tuple[str, str, Direction], int],
        ] = {}
        self._sample_completed_gateways: set[str] = set()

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
                f"[PositionMonitor] Configured gateways are not connected: {missing}"
            )
        self.logger.info(
            f"[PositionMonitor] Initialized gateways={self.monitor_gateways}, "
            f"interval_seconds={self.interval_seconds}, "
            f"response_timeout_seconds={self.response_timeout_seconds}, "
            f"force_refresh={self.force_refresh}, "
            f"max_age_seconds={self.max_age_seconds}"
        )

    def on_start(self) -> None:
        super().on_start()
        self._worker = threading.Thread(
            target=self._run_sampler,
            name="PositionMonitorSampler",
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

    def on_position(self, position: PositionData) -> None:
        if not position.is_query_snapshot:
            return
        gateway = str(position.gateway_name).upper()
        if gateway not in self.monitor_gateways:
            return

        with self._condition:
            if not self._current_sample_id:
                return
            if position.query_id != self._current_sample_id:
                return
            symbol = str(position.symbol).strip()
            if not symbol:
                return

            if position.direction not in {Direction.BUY, Direction.SELL}:
                return

            account_id = str(position.account_id).strip()
            row_key = (account_id, symbol, position.direction)
            gateway_positions = self._sample_positions.setdefault(gateway, {})
            previous_volume = gateway_positions.get(row_key)
            gateway_positions[row_key] = int(position.volume)
            if previous_volume is not None:
                self.logger.debug(
                    "[PositionMonitor] Replaced duplicate position row "
                    f"gateway={gateway} account_id={account_id or '<unknown>'} "
                    f"symbol={symbol} direction={position.direction.value} "
                    f"previous_volume={previous_volume} volume={position.volume}"
                )

    def on_position_sync_done(
        self,
        gateway_name: str,
        query_id: str = "",
    ) -> None:
        gateway = str(gateway_name).upper()
        if gateway not in self.monitor_gateways:
            return
        with self._condition:
            if not self._current_sample_id:
                return
            if query_id != self._current_sample_id:
                return
            self._sample_completed_gateways.add(gateway)
            self._condition.notify_all()

    def _run_sampler(self) -> None:
        self.logger.info("[PositionMonitor] Sampler thread started")
        while not self._stop_event.is_set():
            try:
                self._sample()
            except Exception as exc:
                self.logger.exception(f"[PositionMonitor] Sample failed: {exc}")
            if self._stop_event.wait(self.interval_seconds):
                return

    def _sample(self) -> bool:
        with self._sample_lock:
            now = self._beijing_now()
            sample_id = now.strftime("%Y%m%d-%H%M%S")
            with self._condition:
                self._current_sample_id = sample_id
                self._sample_positions = {
                    gateway: {} for gateway in self.monitor_gateways
                }
                self._sample_completed_gateways = set()

            query_failed_gateways = set()
            for gateway in self.monitor_gateways:
                try:
                    self.query_position(
                        "",
                        gateway,
                        query_id=sample_id,
                        force_refresh=self.force_refresh,
                        max_age_ms=self._query_max_age_ms(),
                    )
                except Exception as exc:
                    query_failed_gateways.add(gateway)
                    self.logger.exception(
                        f"[PositionMonitor] Position query failed "
                        f"gateway={gateway}: {exc}"
                    )

            completed = self._wait_for_gateways(query_failed_gateways)
            with self._condition:
                positions = self._snapshot_positions_unlocked()
                self._current_sample_id = None

            failed_gateways = [
                gateway
                for gateway in self.monitor_gateways
                if gateway not in completed
            ]
            complete = not failed_gateways
            if complete:
                snapshot = self._build_success_snapshot(sample_id, now, positions)
                self._write_latest_success(snapshot)

            self._write_status(
                now=now,
                complete=complete,
                succeeded_gateways=completed,
                failed_gateways=failed_gateways,
            )
            return complete

    def _query_max_age_ms(self) -> Optional[int]:
        if self.force_refresh or self.max_age_seconds is None:
            return None
        return int(self.max_age_seconds * 1000)

    def _wait_for_gateways(
        self,
        failed_gateways: Optional[set[str]] = None,
    ) -> List[str]:
        failed_gateways = failed_gateways or set()
        deadline = time.monotonic() + self.response_timeout_seconds
        with self._condition:
            while True:
                completed = [
                    gateway
                    for gateway in self.monitor_gateways
                    if gateway in self._sample_completed_gateways
                    and gateway not in failed_gateways
                ]
                if (
                    len(completed) + len(failed_gateways)
                    == len(self.monitor_gateways)
                ):
                    return completed
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    return completed
                self._condition.wait(remaining)

    def _snapshot_positions_unlocked(self) -> Dict[str, List[Dict[str, int]]]:
        result = {}
        for gateway in self.monitor_gateways:
            positions_by_symbol: Dict[str, Dict[str, int]] = {}
            for (_, symbol, direction), volume in self._sample_positions.get(
                gateway,
                {},
            ).items():
                position = positions_by_symbol.setdefault(
                    symbol,
                    {"long_pos": 0, "short_pos": 0},
                )
                if direction == Direction.BUY:
                    position["long_pos"] += int(volume)
                elif direction == Direction.SELL:
                    position["short_pos"] += int(volume)

            rows = []
            for symbol, position in sorted(positions_by_symbol.items()):
                long_pos = int(position.get("long_pos", 0))
                short_pos = int(position.get("short_pos", 0))
                rows.append({
                    "symbol": symbol,
                    "net_pos": long_pos - short_pos,
                    "long_pos": long_pos,
                    "short_pos": short_pos,
                })
            result[gateway] = rows
        return result

    def _build_success_snapshot(
        self,
        sample_id: str,
        now: datetime,
        positions: Dict[str, List[Dict[str, int]]],
    ) -> Dict[str, Any]:
        return {
            "sample_id": sample_id,
            "timestamp_ms": int(now.timestamp() * 1000),
            "time": now.isoformat(timespec="seconds"),
            "timezone": "Asia/Shanghai",
            "complete": True,
            "gateways": positions,
        }

    def _write_latest_success(self, snapshot: Dict[str, Any]) -> None:
        self._atomic_write(self.LATEST_SUCCESS_PATH, snapshot)
        history_path = os.path.join(
            self.OUTPUT_DIR,
            f"position_history_{snapshot['sample_id'][:8]}.json",
        )
        history = self._read_json(history_path, [])
        if not isinstance(history, list):
            history = []
        history.append(snapshot)
        self._atomic_write(history_path, history)
        self.logger.info(
            f"[PositionMonitor] Position snapshot updated: sample_id={snapshot['sample_id']}"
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
            message = "Position snapshot updated."
        elif succeeded_gateways:
            message = (
                "Position snapshot not updated because "
                f"{', '.join(failed_gateways)} did not finish."
            )
        else:
            message = "Position snapshot not updated because no gateway finished."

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
            self.logger.warning(f"[PositionMonitor] {message}")

    def _load_config(self) -> Dict[str, Any]:
        if not os.path.isfile(self.CONFIG_PATH):
            raise FileNotFoundError(
                f"[PositionMonitor] Missing config file: {self.CONFIG_PATH}"
            )
        with open(self.CONFIG_PATH, "r", encoding="utf-8") as file:
            config = json.load(file)
        if not isinstance(config, dict):
            raise ValueError("[PositionMonitor] config.json must contain an object")
        return config

    @staticmethod
    def _parse_gateways(config: Dict[str, Any]) -> List[str]:
        raw_gateways = config.get("gateways")
        if not isinstance(raw_gateways, list) or not raw_gateways:
            raise ValueError("[PositionMonitor] gateways must be a non-empty array")
        return list(dict.fromkeys(str(g).strip().upper() for g in raw_gateways if str(g).strip()))

    @staticmethod
    def _as_bool(value: Any, field: str) -> bool:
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
        raise ValueError(f"[PositionMonitor] {field} must be a boolean")

    @staticmethod
    def _optional_positive_float(value: Any, field: str) -> Optional[float]:
        if value is None or value == "":
            return None
        return PositionMonitor._positive_float(value, field)

    @staticmethod
    def _positive_float(value: Any, field: str) -> float:
        try:
            parsed = float(value)
        except (TypeError, ValueError) as exc:
            raise ValueError(f"[PositionMonitor] {field} must be numeric") from exc
        if parsed <= 0:
            raise ValueError(f"[PositionMonitor] {field} must be > 0")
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
