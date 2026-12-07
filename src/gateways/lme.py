from __future__ import annotations

import json
import math
import threading
import time
import uuid
from datetime import datetime, timezone
from typing import Any, Dict, Optional
from zoneinfo import ZoneInfo

import zmq

from src.constants import DEFAULT_GATEWAY_TIMEOUT_SECONDS
from src.engine import TradingEngine
from src.gateways.capabilities import GatewayCapabilityMixin
from src.models import (
    GatewayName,
    OrderData,
    TickData,
)


SCHEMA_VERSION = 1
DEFAULT_HOST = "116.239.24.112"
DEFAULT_PUB_PORT = 25586
DEFAULT_REP_PORT = 25585
MARKET_DATA_TICK_KINDS = frozenset({"book", "trade", "indicative"})
BEIJING_TIMEZONE = ZoneInfo("Asia/Shanghai")


class LmeGateway(GatewayCapabilityMixin):
    """Market-data adapter for the standalone LME ZeroMQ proxy.

    lme-proxy is TAP/FIU-style PUB/REP and has no order entry. Trading
    methods are rejected locally because the proxy always reports
    td_enabled=false.
    """

    def __init__(
        self,
        engine: TradingEngine,
        gateway_name: str = GatewayName.LME.value,
    ) -> None:
        self.engine = engine
        self.gateway_name = gateway_name
        self.logger = engine.logger

        self.host = DEFAULT_HOST
        self.pub_port = DEFAULT_PUB_PORT
        self.rep_port = DEFAULT_REP_PORT
        self.client_id = "multi-market-engine"
        self.strategy_id = "default"
        self.symbols: list[str] = []
        self.command_timeout_ms = 10_000
        self.heartbeat_interval_seconds = 10.0
        self.reconnect_max_attempts = 5
        self.reconnect_initial_delay = 2.0
        self.reconnect_max_delay = 60.0

        self.context: Optional[zmq.Context] = None
        self.sub_socket: Optional[zmq.Socket] = None
        self.command_socket: Optional[zmq.Socket] = None
        self.command_lock = threading.Lock()
        self.socket_lock = threading.RLock()
        self.reconnect_lock = threading.Lock()
        self.stop_event = threading.Event()
        self.receiver_thread: Optional[threading.Thread] = None
        self.heartbeat_thread: Optional[threading.Thread] = None
        self.connected = False
        self.feed_ready = False
        self.reconnect_attempts = 0
        self._initialize_gateway_capabilities(client_td_enabled=False)

    def connect(
        self,
        config: Dict[str, Any],
        timeout: int = DEFAULT_GATEWAY_TIMEOUT_SECONDS,
    ) -> bool:
        self._apply_config(config)
        if "CommandTimeoutMs" not in config:
            self.command_timeout_ms = max(int(float(timeout) * 1000), 1)
        self.logger.info(
            f"[LME] Connecting to LME Proxy PUB={self.host}:{self.pub_port} "
            f"REP={self.host}:{self.rep_port}"
        )
        try:
            self.stop_event.clear()
            self.context = zmq.Context()
            self._setup_sockets()
            ping_data = self._command_data("ping", self._send_command("ping"))
            self._update_proxy_capabilities(ping_data)
            if ping_data.get("transport_ready") is False:
                raise RuntimeError(
                    "LME Proxy transport is not ready: "
                    f"{ping_data}"
                )
            if not ping_data.get("ready"):
                self.logger.warning(
                    "[LME] Proxy is reachable but the Core L2 feed is not "
                    f"synchronized yet: {ping_data}"
                )
            self.feed_ready = bool(ping_data.get("ready"))

            self.connected = True
            self.reconnect_attempts = 0
            self.receiver_thread = threading.Thread(
                target=self._receiver_loop,
                name="lme-proxy-events",
                daemon=True,
            )
            self.receiver_thread.start()

            # The SUB socket must be live before register, because the proxy
            # may republish the current book in the subscribe response path.
            time.sleep(0.05)
            self._subscribe_symbols()

            self.heartbeat_thread = threading.Thread(
                target=self._heartbeat_loop,
                name="lme-proxy-heartbeat",
                daemon=True,
            )
            self.heartbeat_thread.start()
            self.logger.info("[LME] Connected to standalone LME Proxy")
            return True
        except Exception as exc:
            self.logger.error(f"[LME] Proxy connection failed: {exc}")
            self.connected = False
            self.stop_event.set()
            if self.receiver_thread and self.receiver_thread.is_alive():
                self.receiver_thread.join(timeout=1)
            self._close_transport()
            return False

    def _apply_config(self, config: Dict[str, Any]) -> None:
        self._configure_gateway_capabilities(
            client_md_enabled=config.get("EnableMD", self.client_md_enabled),
            client_td_enabled=config.get("EnableTD", self.client_td_enabled),
        )
        self.host = str(config.get("ZMQ_HOST", self.host))
        self.pub_port = int(config.get("ZMQ_PUB_PORT", self.pub_port))
        self.rep_port = int(config.get("ZMQ_REP_PORT", self.rep_port))
        self.client_id = str(config.get("ClientID", self.client_id)).strip()
        self.strategy_id = str(config.get("StrategyID", self.strategy_id)).strip()
        raw_symbols = config.get("Symbols", config.get("symbols", []))
        if isinstance(raw_symbols, str):
            raw_symbols = raw_symbols.split(",")
        symbols: list[str] = []
        seen: set[str] = set()
        for symbol in raw_symbols:
            if not str(symbol).strip():
                continue
            canonical = self._canonical_symbol(symbol)
            if canonical not in seen:
                seen.add(canonical)
                symbols.append(canonical)
        self.symbols = symbols
        self.command_timeout_ms = int(
            config.get("CommandTimeoutMs", self.command_timeout_ms)
        )
        self.heartbeat_interval_seconds = float(
            config.get(
                "HeartbeatIntervalSeconds",
                self.heartbeat_interval_seconds,
            )
        )
        self.reconnect_max_attempts = int(
            config.get("ReconnectMaxAttempts", self.reconnect_max_attempts)
        )
        self.reconnect_initial_delay = float(
            config.get("ReconnectInitialDelaySeconds", self.reconnect_initial_delay)
        )
        self.reconnect_max_delay = float(
            config.get("ReconnectMaxDelaySeconds", self.reconnect_max_delay)
        )
        if not self.client_id or not self.strategy_id:
            raise ValueError("LME Proxy ClientID and StrategyID must not be empty")

    @staticmethod
    def _canonical_symbol(value: Any) -> str:
        text = str(value).strip()
        if not text:
            raise ValueError("LME symbol must not be empty")
        if text.isdigit():
            return str(int(text))
        parts = [part.strip().upper() for part in text.split(":")]
        if len(parts) != 4 or any(not part for part in parts):
            raise ValueError(
                "LME symbol must use ExchangeNo:CommodityType:CommodityNo:ContractNo "
                "or a numeric TradableInstrumentID"
            )
        return ":".join(parts)

    def _setup_sockets(self) -> None:
        if self.context is None:
            raise RuntimeError("ZMQ context is not initialized")
        with self.socket_lock:
            self.sub_socket = self.context.socket(zmq.SUB)
            self.sub_socket.setsockopt(zmq.LINGER, 0)
            topics = ["status.LME", "errors.LME"]
            if self.md_enabled:
                topics.append("marketdata.LME.")
            for topic in topics:
                self.sub_socket.setsockopt_string(zmq.SUBSCRIBE, topic)
            self.sub_socket.connect(f"tcp://{self.host}:{self.pub_port}")
            self._connect_command_socket()

    def _connect_command_socket(self) -> None:
        if self.context is None:
            raise RuntimeError("ZMQ context is not initialized")
        self.command_socket = self.context.socket(zmq.REQ)
        self.command_socket.setsockopt(zmq.LINGER, 0)
        self.command_socket.connect(f"tcp://{self.host}:{self.rep_port}")

    def _reset_command_socket_unlocked(self) -> None:
        if self.command_socket is not None:
            self.command_socket.close(0)
        self._connect_command_socket()

    def _send_command(
        self,
        action: str,
        payload: Optional[Dict[str, Any]] = None,
    ) -> Dict[str, Any]:
        request = {
            "action": action,
            "request_id": uuid.uuid4().hex,
        }
        if payload:
            request.update(payload)
        with self.command_lock:
            if self.command_socket is None:
                raise RuntimeError("LME Proxy command socket is not connected")
            try:
                self.command_socket.send_json(request)
                if not self.command_socket.poll(self.command_timeout_ms):
                    self._reset_command_socket_unlocked()
                    raise TimeoutError(f"LME Proxy command timed out: {action}")
                response = self.command_socket.recv_json()
            except TimeoutError:
                raise
            except Exception:
                self._reset_command_socket_unlocked()
                raise
        version = int(response.get("schema_version", 0) or 0)
        if version > SCHEMA_VERSION:
            raise RuntimeError(
                f"unsupported LME Proxy schema_version={version}"
            )
        return response

    @staticmethod
    def _command_data(action: str, response: Dict[str, Any]) -> Any:
        if response.get("status") != "ok":
            error = response.get("error") or {}
            message = error.get("message") or "unknown error"
            raise RuntimeError(f"LME Proxy command failed: {action}: {message}")
        return response.get("data")

    def _identity_payload(self) -> Dict[str, Any]:
        return {
            "client_id": self.client_id,
            "strategy_id": self.strategy_id,
        }

    def _subscribe_symbols(self) -> None:
        if not self.symbols:
            return
        self._require_md_enabled("subscribe_market_data", self.symbols)
        response = self._send_command(
            "subscribe_market_data",
            {
                **self._identity_payload(),
                "symbols": self.symbols,
            },
        )
        self._command_data("subscribe_market_data", response)
        self.logger.info(f"[LME] Proxy subscribed symbols={self.symbols}")

    def _unsubscribe_symbols(self) -> None:
        if not self.symbols or self.command_socket is None or not self.md_enabled:
            return
        response = self._send_command(
            "unsubscribe_market_data",
            {
                **self._identity_payload(),
                "symbols": self.symbols,
            },
        )
        self._command_data("unsubscribe_market_data", response)

    def _receiver_loop(self) -> None:
        while not self.stop_event.is_set():
            socket = self.sub_socket
            if socket is None:
                self.stop_event.wait(0.1)
                continue
            try:
                if not socket.poll(250):
                    continue
                frames = socket.recv_multipart()
                if len(frames) != 2:
                    self.logger.warning(
                        f"[LME] Ignoring malformed PUB message frames={len(frames)}"
                    )
                    continue
                topic = frames[0].decode("utf-8")
                envelope = json.loads(frames[1].decode("utf-8"))
                if int(envelope.get("schema_version", 0) or 0) > SCHEMA_VERSION:
                    self.logger.error(
                        f"[LME] Unsupported event schema: {envelope.get('schema_version')}"
                    )
                    continue
                self._process_event(
                    topic,
                    str(envelope.get("event", "")),
                    envelope.get("data") or {},
                )
            except zmq.ZMQError:
                if not self.stop_event.is_set():
                    self.logger.warning("[LME] Event socket interrupted")
                self.stop_event.wait(0.1)
            except Exception as exc:
                self.logger.exception(f"[LME] Failed to process Proxy event: {exc}")

    def _process_event(
        self,
        topic: str,
        event: str,
        data: Dict[str, Any],
    ) -> None:
        if event == "marketdata" and not self.md_enabled:
            return
        if event == "marketdata":
            if not self._should_emit_tick(data):
                return
            if not self.symbols or data.get("symbol") in self.symbols:
                self.engine.put_tick(self._tick(data))
        elif event == "status":
            self.feed_ready = bool(data.get("ready") or data.get("md_ready"))
            status = str(data.get("status") or "")
            reason = data.get("reason") or ""
            if self.feed_ready:
                self.logger.info(
                    f"[LME] Proxy feed ready status={status or 'ready'} "
                    f"reason={reason}"
                )
            else:
                self.logger.warning(
                    f"[LME] Proxy feed not ready status={status} "
                    f"reason={reason} data={data}"
                )
        elif event == "error":
            self.logger.error(
                f"[LME] Proxy error code={data.get('code')} "
                f"message={data.get('message')}"
            )
        else:
            self.logger.debug(f"[LME] Ignoring event={event} topic={topic}")

    @classmethod
    def _should_emit_tick(cls, data: Dict[str, Any]) -> bool:
        kind = str(data.get("kind") or "").strip().lower()
        if kind:
            return kind in MARKET_DATA_TICK_KINDS
        return any(
            data.get(field) is not None
            for field in (
                "bid_price_1",
                "ask_price_1",
                "last_price",
            )
        )

    def _tick(self, data: Dict[str, Any]) -> TickData:
        exchange_time = str(data.get("exchange_time") or "")
        symbol = str(data.get("symbol") or "")
        return TickData(
            symbol=symbol,
            exchange=str(data.get("exchange") or "LME"),
            last_price=self._safe_float(data.get("last_price")),
            volume=self._safe_int(data.get("volume")),
            open_interest=self._safe_float(data.get("open_interest")),
            upper_limit=self._safe_float(data.get("upper_limit")),
            lower_limit=self._safe_float(data.get("lower_limit")),
            update_time=self._time_part(exchange_time),
            update_millisec=self._safe_int(data.get("exchange_timestamp")),
            int_time=self._int_time(exchange_time),
            local_time=self._safe_int(data.get("local_time")),
            bid_price_1=self._safe_float(data.get("bid_price_1")),
            bid_volume_1=self._safe_int(data.get("bid_volume_1")),
            ask_price_1=self._safe_float(data.get("ask_price_1")),
            ask_volume_1=self._safe_int(data.get("ask_volume_1")),
            gateway_name=self.gateway_name,
            gateway_symbol=symbol,
        )

    @staticmethod
    def _safe_float(value: Any, default: float = 0.0) -> float:
        if value in (None, ""):
            return default
        try:
            parsed = float(value)
            return parsed if math.isfinite(parsed) else default
        except (TypeError, ValueError, OverflowError):
            return default

    @classmethod
    def _safe_int(cls, value: Any, default: int = 0) -> int:
        if value in (None, ""):
            return default
        try:
            return int(cls._safe_float(value, float(default)))
        except (TypeError, ValueError, OverflowError):
            return default

    @classmethod
    def _time_part(cls, value: str) -> str:
        if not value:
            return ""
        beijing_time = cls._beijing_datetime(value)
        if beijing_time is not None:
            return beijing_time.strftime("%H:%M:%S")
        if " " not in value:
            return value.split(".")[0]
        return value.split(" ", 1)[1].split(".")[0]

    @classmethod
    def _int_time(cls, value: str) -> int:
        if not value:
            return 0
        parsed = cls._beijing_datetime(value)
        if parsed is None:
            time_part = value.split(" ", 1)[-1]
            for fmt in ("%H:%M:%S.%f", "%H:%M:%S"):
                try:
                    parsed = datetime.strptime(time_part, fmt)
                    break
                except ValueError:
                    continue
        if parsed is None:
            return 0
        return (
            parsed.hour * 10_000_000
            + parsed.minute * 100_000
            + parsed.second * 1_000
            + parsed.microsecond // 1_000
        )

    @staticmethod
    def _beijing_datetime(value: str) -> Optional[datetime]:
        for fmt in ("%Y-%m-%d %H:%M:%S.%f", "%Y-%m-%d %H:%M:%S"):
            try:
                utc_time = datetime.strptime(value, fmt).replace(
                    tzinfo=timezone.utc
                )
                return utc_time.astimezone(BEIJING_TIMEZONE)
            except ValueError:
                continue
        return None

    def send_order(
        self,
        *args: Any,
        **kwargs: Any,
    ) -> str:
        self._require_td_enabled("place_order")
        raise RuntimeError("LME Engine Gateway rejected place_order locally: td_enabled=false")

    def cancel_order(self, order: OrderData, strategy_id: str = "") -> None:
        self._require_td_enabled("cancel_order")

    def query_account(self, *args: Any, **kwargs: Any) -> None:
        self._require_td_enabled("get_account")

    def query_position(self, *args: Any, **kwargs: Any) -> None:
        self._require_td_enabled("get_positions")

    def query_order(self, *args: Any, **kwargs: Any) -> None:
        self._require_td_enabled("get_orders")

    def ping(self) -> bool:
        data = self._command_data("ping", self._send_command("ping"))
        self._update_proxy_capabilities(data)
        self.feed_ready = bool(data.get("ready"))
        if data.get("transport_ready") is False:
            return False
        return True

    def _heartbeat_loop(self) -> None:
        while not self.stop_event.wait(self.heartbeat_interval_seconds):
            try:
                if not self.ping():
                    raise RuntimeError("LME Proxy transport is not ready")
            except Exception as exc:
                self.connected = False
                self.logger.error(f"[LME] Proxy heartbeat failed: {exc}")
                self._reconnect(str(exc))

    def _reconnect(self, reason: str) -> None:
        if not self.reconnect_lock.acquire(blocking=False):
            return
        try:
            while (
                not self.stop_event.is_set()
                and (
                    self.reconnect_max_attempts < 0
                    or self.reconnect_attempts < self.reconnect_max_attempts
                )
            ):
                self.reconnect_attempts += 1
                delay = min(
                    self.reconnect_initial_delay
                    * (2 ** max(0, self.reconnect_attempts - 1)),
                    self.reconnect_max_delay,
                )
                self.logger.warning(
                    f"[LME] Proxy reconnect attempt {self.reconnect_attempts}/"
                    f"{self.reconnect_max_attempts} in {delay}s: {reason}"
                )
                if self.stop_event.wait(delay):
                    return
                try:
                    with self.socket_lock:
                        self._close_sockets()
                        self._setup_sockets()
                    if not self.ping():
                        raise RuntimeError("LME Proxy transport is not ready")
                    time.sleep(0.05)
                    if self.md_enabled:
                        self._subscribe_symbols()
                    self.connected = True
                    self.reconnect_attempts = 0
                    self.logger.info("[LME] Proxy reconnect succeeded")
                    return
                except Exception as exc:
                    reason = str(exc)
                    self.logger.error(f"[LME] Proxy reconnect failed: {exc}")
            if not self.stop_event.is_set():
                self.engine.fail_gateway(
                    self.gateway_name,
                    f"LME Proxy reconnect attempts exhausted: {reason}",
                )
        finally:
            self.reconnect_lock.release()

    def is_connected(self) -> bool:
        return self.connected

    def _close_sockets(self) -> None:
        for socket in (self.sub_socket, self.command_socket):
            if socket is not None:
                socket.close(0)
        self.sub_socket = None
        self.command_socket = None

    def _close_transport(self) -> None:
        with self.socket_lock:
            self._close_sockets()
            if self.context is not None:
                self.context.term()
            self.context = None

    def close(self) -> None:
        if self.command_socket is not None:
            try:
                self._unsubscribe_symbols()
            except Exception as exc:
                self.logger.warning(f"[LME] Proxy unsubscribe failed: {exc}")
        self.connected = False
        self.stop_event.set()
        current = threading.current_thread()
        for thread in (self.receiver_thread, self.heartbeat_thread):
            if thread and thread is not current and thread.is_alive():
                thread.join(timeout=2)
        self._close_transport()
        self.logger.info("[LME] Proxy connection closed")
