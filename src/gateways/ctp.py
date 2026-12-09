from __future__ import annotations

import json
import threading
import time
import uuid
from typing import Any, Dict, Optional, Union

import zmq

from src.constants import DEFAULT_GATEWAY_TIMEOUT_SECONDS
from src.engine import TradingEngine
from src.gateways.capabilities import GatewayCapabilityMixin
from src.trader_session import (
    gateway_trading_halted,
    is_trader_session_halt_status,
    latch_trader_session_halt,
    mark_session_ready,
    refuse_if_halted,
)
from src.models import (
    AccountData,
    Direction,
    GatewayName,
    Offset,
    OrderData,
    OrderQueryStatus,
    OrderStatus,
    PositionData,
    Status,
    TickData,
    TradeData,
)


SCHEMA_VERSION = 1
PENDING_STATUSES = frozenset({Status.SUBMITTED, Status.PARTTRADED})


def snapshot_command_payload(
    force_refresh: bool = True,
    max_age_ms: Optional[int] = None,
) -> Dict[str, Any]:
    if force_refresh:
        return {"force_refresh": True}
    if max_age_ms is None:
        return {}
    return {"max_age_ms": int(max_age_ms)}
NOT_READY_STATUSES = frozenset(
    {
        "MD_DISCONNECTED",
        "MD_LOGIN_FAILED",
        "TD_DISCONNECTED",
        "TD_AUTH_FAILED",
        "TD_LOGIN_FAILED",
        "SETTLEMENT_CONFIRM_FAILED",
    }
)


class CtpGateway(GatewayCapabilityMixin):
    """Trading-engine adapter for the independent CTP ZeroMQ proxy."""

    def __init__(
        self,
        engine: TradingEngine,
        config: Optional[Dict[str, Any]] = None,
        gateway_name: str = GatewayName.CTP.value,
    ) -> None:
        self.engine = engine
        self.gateway_name = gateway_name
        self._log_prefix = f"[{gateway_name}]"
        self.logger = engine.logger

        self.host = "127.0.0.1"
        self.pub_port = 5565
        self.rep_port = 5566
        self.client_id = "multi-market-engine"
        self.strategy_id = "default"
        self.symbols: list[str] = []
        self.command_timeout_ms = 10_000
        self.heartbeat_interval_seconds = 10.0
        self.reconnect_max_attempts = 5
        self.reconnect_initial_delay = 2.0
        self.reconnect_max_delay = 60.0
        self._command_timeout_configured = False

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
        self._trader_session_halted = False
        self._initialize_gateway_capabilities()
        self.reconnect_attempts = 0
        self._seen_events: dict[tuple[Any, ...], float] = {}
        self._client_order_ids: set[str] = set()

        if config is not None:
            self._apply_config(config)

    def connect(self, timeout: int = DEFAULT_GATEWAY_TIMEOUT_SECONDS) -> bool:
        if not self._command_timeout_configured:
            self.command_timeout_ms = max(int(float(timeout) * 1000), 1)
        self.logger.info(
            f"{self._log_prefix} Connecting to Proxy PUB={self.host}:{self.pub_port} "
            f"REP={self.host}:{self.rep_port}"
        )
        try:
            self.stop_event.clear()
            self.context = zmq.Context()
            self._setup_sockets()
            self._require_proxy_ready()

            self.connected = True
            self.reconnect_attempts = 0
            self.receiver_thread = threading.Thread(
                target=self._receiver_loop,
                name=f"{self.gateway_name.lower()}-proxy-events",
                daemon=True,
            )
            self.receiver_thread.start()

            # Let the SUB connection establish before asking the Proxy to publish
            # subscription callbacks.
            time.sleep(0.05)
            self._subscribe_symbols()

            self.heartbeat_thread = threading.Thread(
                target=self._heartbeat_loop,
                name=f"{self.gateway_name.lower()}-proxy-heartbeat",
                daemon=True,
            )
            self.heartbeat_thread.start()
            self.logger.info(f"{self._log_prefix} Connected to standalone Proxy")
            return True
        except Exception as exc:
            self.logger.error(f"{self._log_prefix} Proxy connection failed: {exc}")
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
        self.host = str(config.get("ZMQ_HOST", self.host)).strip()
        self.pub_port = int(config.get("ZMQ_PUB_PORT", self.pub_port))
        self.rep_port = int(config.get("ZMQ_REP_PORT", self.rep_port))
        self.client_id = str(config.get("ClientID", self.client_id)).strip()
        self.strategy_id = str(config.get("StrategyID", self.strategy_id)).strip()
        raw_symbols = config.get("Symbols", config.get("symbols", []))
        if isinstance(raw_symbols, str):
            raw_symbols = raw_symbols.split(",")
        self.symbols = list(
            dict.fromkeys(
                str(symbol).strip()
                for symbol in raw_symbols
                if str(symbol).strip()
            )
        )
        if "CommandTimeoutMs" in config:
            self.command_timeout_ms = int(config["CommandTimeoutMs"])
            self._command_timeout_configured = True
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
        if not self.host:
            raise ValueError(f"{self.gateway_name} Proxy host must not be empty")
        if not self.client_id or not self.strategy_id:
            raise ValueError(
                f"{self.gateway_name} Proxy ClientID and StrategyID must not be empty"
            )

    def _setup_sockets(self) -> None:
        if self.context is None:
            raise RuntimeError("ZMQ context is not initialized")
        with self.socket_lock:
            self.sub_socket = self.context.socket(zmq.SUB)
            self.sub_socket.setsockopt(zmq.LINGER, 0)
            topics = [
                f"status.{self.gateway_name}",
                f"errors.{self.gateway_name}",
            ]
            if self.md_enabled:
                topics.append(f"marketdata.{self.gateway_name}.")
            if self.td_enabled:
                topics.extend(("orders.", "trades.", "account.", "positions."))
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
                raise RuntimeError(
                    f"{self.gateway_name} Proxy command socket is not connected"
                )
            try:
                self.command_socket.send_json(request)
                if not self.command_socket.poll(self.command_timeout_ms):
                    self._reset_command_socket_unlocked()
                    raise TimeoutError(
                        f"{self.gateway_name} Proxy command timed out: {action}"
                    )
                response = self.command_socket.recv_json()
            except TimeoutError:
                raise
            except Exception:
                self._reset_command_socket_unlocked()
                raise
        version = int(response.get("schema_version", 0) or 0)
        if version > SCHEMA_VERSION:
            raise RuntimeError(
                f"unsupported {self.gateway_name} Proxy schema_version={version}"
            )
        return response

    def _command_data(self, action: str, response: Dict[str, Any]) -> Any:
        if response.get("status") != "ok":
            error = response.get("error") or {}
            message = error.get("message") or "unknown error"
            raise RuntimeError(
                f"{self.gateway_name} Proxy command failed: {action}: {message}"
            )
        return response.get("data")

    def _require_proxy_ready(self) -> Dict[str, Any]:
        data = self._command_data("ping", self._send_command("ping")) or {}
        if not data.get("ready"):
            raise RuntimeError(
                f"{self.gateway_name} Proxy transport is online but session is not ready"
            )
        if not data.get("database_ready"):
            raise RuntimeError(f"{self.gateway_name} Proxy order database is not ready")
        self._update_proxy_capabilities(data)
        return data

    def _subscribe_symbols(self) -> None:
        if not self.symbols:
            return
        self._require_md_enabled("subscribe_market_data", self.symbols)
        response = self._send_command(
            "subscribe_market_data",
            {
                "client_id": self.client_id,
                "strategy_id": self.strategy_id,
                "symbols": self.symbols,
            },
        )
        self._command_data("subscribe_market_data", response)
        self.logger.info(
            f"{self._log_prefix} Proxy subscribed symbols={self.symbols}"
        )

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
                        f"{self._log_prefix} Ignoring malformed PUB message frames={len(frames)}"
                    )
                    continue
                topic = frames[0].decode("utf-8")
                envelope = json.loads(frames[1].decode("utf-8"))
                if int(envelope.get("schema_version", 0) or 0) > SCHEMA_VERSION:
                    self.logger.error(
                        f"{self._log_prefix} Unsupported event schema: "
                        f"{envelope.get('schema_version')}"
                    )
                    continue
                self._process_event(
                    topic,
                    str(envelope.get("event", "")),
                    envelope.get("data"),
                )
            except zmq.ZMQError:
                if not self.stop_event.is_set():
                    self.logger.warning(
                        f"{self._log_prefix} Event socket interrupted"
                    )
                self.stop_event.wait(0.1)
            except Exception as exc:
                self.logger.exception(f"{self._log_prefix} Failed to process Proxy event: {exc}")

    def _process_event(self, topic: str, event: str, raw_data: Any) -> None:
        if event == "marketdata" and not self.md_enabled:
            return
        if event in {"positions", "position", "order", "trade", "account"} and not self.td_enabled:
            return
        if event == "positions":
            for item in raw_data or []:
                position = self._position(item)
                if position is not None:
                    self.engine.put_position(position)
            return

        data = raw_data or {}
        if event == "marketdata":
            if not self.symbols or data.get("symbol") in self.symbols:
                self.engine.put_tick(self._tick(data))
        elif event == "order":
            if not self._owned(data):
                self._log_unowned_event("order", data)
            elif self._duplicate_event("order", data):
                self.logger.debug(
                    f"{self._log_prefix} Ignoring duplicate order event "
                    f"client_order_id={data.get('client_order_id')}"
                )
            else:
                order = self._order(data)
                self.logger.debug(
                    f"{self._log_prefix} Mapped order owner strategy_id={order.strategy_id} "
                    f"client_order_id={order.client_order_id} "
                    f"broker_order_id={order.broker_order_id}"
                )
                self.engine.put_order(order)
        elif event == "trade":
            if not self._owned(data):
                self._log_unowned_event("trade", data)
            elif self._duplicate_event("trade", data):
                self.logger.debug(
                    f"{self._log_prefix} Ignoring duplicate trade event "
                    f"event_id={data.get('event_id')}"
                )
            else:
                trade = self._trade(data)
                self.logger.debug(
                    f"{self._log_prefix} Mapped trade owner strategy_id={trade.strategy_id} "
                    f"event_id={trade.event_id} order_id={trade.order_id}"
                )
                self.engine.put_trade(trade)
        elif event == "account":
            self.engine.put_account(self._account(data))
        elif event == "position":
            position = self._position(data)
            if position is not None:
                self.engine.put_position(position)
        elif event == "status":
            trading_day = data.get("trading_day") or data.get("TradingDay")
            if trading_day and self.gateway_name in {
                GatewayName.CTP.value,
                GatewayName.RH_CN.value,
            }:
                note = getattr(self.engine, "note_trading_day", None)
                if callable(note):
                    note(str(trading_day))
            status = str(data.get("status", "")).upper()
            if gateway_trading_halted(self):
                self.connected = False
                self.logger.error(
                    f"{self._log_prefix} Ignoring status after trader session halt "
                    f"(halt does not clear on TD_READY): {data}"
                )
            elif is_trader_session_halt_status(status):
                latch_trader_session_halt(self, status, data)
            elif status in NOT_READY_STATUSES:
                self.connected = False
                self.logger.warning(f"{self._log_prefix} Proxy session not ready: {data}")
        elif topic.startswith("errors."):
            self.logger.error(f"{self._log_prefix} Proxy error event={event} data={data}")
        else:
            self.logger.debug(f"{self._log_prefix} Ignoring event={event} topic={topic}")

    def _owned(self, data: Dict[str, Any]) -> bool:
        client_id = str(data.get("client_id") or "")
        strategy_id = str(data.get("strategy_id") or "")
        return client_id == self.client_id and bool(strategy_id)

    def _log_unowned_event(self, event: str, data: Dict[str, Any]) -> None:
        client_id = str(data.get("client_id") or "")
        strategy_id = str(data.get("strategy_id") or "")
        message = (
            f"{self._log_prefix} Ignoring unowned {event} event "
            f"client_id={client_id or '<empty>'} "
            f"strategy_id={strategy_id or '<empty>'} "
            f"client_order_id={data.get('client_order_id')} "
            f"trade_id={data.get('trade_id')}"
        )
        if client_id and client_id != self.client_id:
            self.logger.debug(message)
        else:
            self.logger.error(message)

    def _duplicate_event(self, event: str, data: Dict[str, Any]) -> bool:
        key = (
            event,
            data.get("client_order_id"),
            data.get("order_id"),
            data.get("order_ref"),
            data.get("trade_id"),
            data.get("status"),
            data.get("traded"),
        )
        now = time.monotonic()
        previous = self._seen_events.get(key)
        self._seen_events[key] = now
        if len(self._seen_events) > 2_000:
            self._seen_events = {
                item: timestamp
                for item, timestamp in self._seen_events.items()
                if now - timestamp < 5
            }
        return previous is not None and now - previous < 1

    def _tick(self, data: Dict[str, Any]) -> TickData:
        return TickData(
            symbol=str(data.get("symbol", "")),
            exchange=str(data.get("exchange", "")),
            last_price=float(data.get("last_price") or 0),
            volume=int(data.get("volume") or 0),
            open_interest=float(data.get("open_interest") or 0),
            upper_limit=float(data.get("upper_limit") or 0),
            lower_limit=float(data.get("lower_limit") or 0),
            update_time=str(data.get("update_time", "")),
            update_millisec=int(data.get("update_millisec") or 0),
            int_time=int(data.get("int_time") or 0),
            local_time=int(data.get("local_time") or 0),
            bid_price_1=float(data.get("bid_price_1") or 0),
            bid_volume_1=int(data.get("bid_volume_1") or 0),
            ask_price_1=float(data.get("ask_price_1") or 0),
            ask_volume_1=int(data.get("ask_volume_1") or 0),
            gateway_name=self.gateway_name,
        )

    def _order(self, data: Dict[str, Any]) -> OrderData:
        client_order_id = str(data.get("client_order_id") or "")
        if client_order_id:
            self._client_order_ids.add(client_order_id)
        order_id = client_order_id or str(
            data.get("order_id") or data.get("order_ref") or ""
        )
        return OrderData(
            symbol=str(data.get("symbol", "")),
            exchange=str(data.get("exchange", "")),
            order_id=order_id,
            direction=self._direction(data.get("direction")),
            offset=self._offset(data.get("offset")),
            price=float(data.get("price") or 0),
            volume=int(data.get("volume") or 0),
            traded=int(data.get("traded") or 0),
            status=OrderStatus(
                self._status(data.get("status")),
                str(data.get("status_message", "")),
            ),
            order_ref=str(data.get("order_ref") or ""),
            gateway_name=self.gateway_name,
            front_id=int(data.get("front_id") or 0),
            session_id=int(data.get("session_id") or 0),
            account_id=str(data.get("account_id") or ""),
            client_id=str(data.get("client_id") or ""),
            strategy_id=str(data.get("strategy_id") or ""),
            client_order_id=client_order_id,
            broker_order_id=str(data.get("order_id") or ""),
        )

    def _trade(self, data: Dict[str, Any]) -> TradeData:
        return TradeData(
            symbol=str(data.get("symbol", "")),
            exchange=str(data.get("exchange", "")),
            trade_id=str(data.get("trade_id", "")),
            order_id=str(
                data.get("client_order_id")
                or data.get("order_id")
                or data.get("order_ref")
                or ""
            ),
            direction=self._direction(data.get("direction")),
            offset=self._offset(data.get("offset")),
            price=float(data.get("price") or 0),
            volume=int(data.get("volume") or 0),
            trade_time=str(data.get("trade_time", "")),
            gateway_name=self.gateway_name,
            event_id=str(data.get("event_id") or ""),
            account_id=str(data.get("account_id") or ""),
            client_id=str(data.get("client_id") or ""),
            strategy_id=str(data.get("strategy_id") or ""),
            trading_day=str(data.get("trading_day") or ""),
            trade_cursor=int(data.get("trade_cursor") or 0),
        )

    @staticmethod
    def _local_order_payload(data: Dict[str, Any]) -> Dict[str, Any]:
        payload = data.get("payload") or {}
        if isinstance(payload, str):
            payload = json.loads(payload)
        normalized = dict(payload) if isinstance(payload, dict) else {}
        normalized.update({
            "client_id": data.get("client_id", ""),
            "strategy_id": data.get("strategy_id", ""),
            "client_order_id": data.get("client_order_id", ""),
            "order_ref": data.get("order_ref", ""),
            "order_id": data.get("order_sys_id", ""),
            "symbol": data.get("symbol") or normalized.get("symbol", ""),
            "front_id": data.get("front_id") or 0,
            "session_id": data.get("session_id") or 0,
            "exchange": data.get("exchange_id") or normalized.get("exchange", ""),
            "status": data.get("status", "UNKNOWN"),
        })
        if str(normalized["status"]).upper() in {"PENDING_SUBMIT", "ACCEPTED"}:
            normalized["status"] = Status.SUBMITTED.value
        return normalized

    def get_latest_trade_cursor(self, strategy_id: str) -> int:
        data = self._command_data(
            "get_trade_cursor",
            self._send_command(
                "get_trade_cursor",
                {"client_id": self.client_id, "strategy_id": strategy_id},
            ),
        ) or {}
        return int(data.get("cursor") or 0)

    def iter_persisted_trades(self, strategy_id: str, after_id: int):
        cursor = max(int(after_id), 0)
        while True:
            page = self._command_data(
                "get_trades",
                self._send_command(
                    "get_trades",
                    {
                        "client_id": self.client_id,
                        "strategy_id": strategy_id,
                        "after_id": cursor,
                        "limit": 500,
                    },
                ),
            )
            if not isinstance(page, dict) or not isinstance(page.get("trades"), list):
                raise TypeError("CTP Proxy get_trades returned invalid data")
            page_cursor = cursor
            for item in page["trades"]:
                if not isinstance(item, dict):
                    raise TypeError("CTP Proxy get_trades returned invalid trade payload")
                trade = self._trade(item)
                if trade.trade_cursor <= page_cursor:
                    raise RuntimeError("CTP Proxy returned non-monotonic trade cursor")
                page_cursor = trade.trade_cursor
                yield trade
            next_cursor = int(page.get("next_after_id") or cursor)
            if page["trades"] and next_cursor != page_cursor:
                raise RuntimeError("CTP Proxy page cursor does not match last trade")
            if not page.get("has_more"):
                break
            if next_cursor <= cursor:
                raise RuntimeError("CTP Proxy trade cursor did not advance")
            cursor = next_cursor

    def get_pending_orders(self, strategy_id: str) -> list[OrderData]:
        broker_rows = self._command_data(
            "get_orders",
            self._send_command("get_orders", {"force_refresh": True}),
        ) or []
        local_rows = self._command_data(
            "get_orders",
            self._send_command(
                "get_orders",
                {
                    "local_only": True,
                    "strategy_only": True,
                    "client_id": self.client_id,
                    "strategy_id": strategy_id,
                },
            ),
        ) or []
        recovered: Dict[str, OrderData] = {}
        for item in local_rows:
            if str(item.get("client_id") or "") != self.client_id:
                continue
            order = self._order(self._local_order_payload(item))
            if order.status.value in PENDING_STATUSES:
                recovered[order.order_id] = order
        for item in broker_rows:
            if not self._owned(item) or str(item.get("strategy_id") or "") != strategy_id:
                continue
            order = self._order(item)
            if order.status.value in PENDING_STATUSES:
                recovered[order.order_id] = order
        return list(recovered.values())

    def _account(self, data: Dict[str, Any]) -> AccountData:
        return AccountData(
            account_id=str(data.get("account_id", "")),
            balance=float(data.get("balance") or 0),
            frozen=float(data.get("frozen") or 0),
            available=float(data.get("available") or 0),
            currency=str(data.get("currency", "")),
            gateway_name=self.gateway_name,
        )

    def _position(
        self,
        data: Dict[str, Any],
        *,
        is_query_snapshot: bool = False,
    ) -> Optional[PositionData]:
        raw_direction = str(data.get("direction", "")).upper()
        if raw_direction == "NET":
            self.logger.warning(
                f"{self._log_prefix} Ignoring NET position unsupported by engine model: {data}"
            )
            return None
        return PositionData(
            symbol=str(data.get("symbol", "")),
            direction=self._direction(raw_direction),
            volume=int(data.get("volume") or 0),
            yesterday_volume=int(data.get("yesterday_volume") or 0),
            gateway_name=self.gateway_name,
            account_id=str(data.get("account_id") or ""),
            is_query_snapshot=is_query_snapshot,
        )

    def _direction(self, value: Any) -> Direction:
        normalized = str(value).upper()
        mapping = {
            "BUY": Direction.BUY,
            "LONG": Direction.BUY,
            "SELL": Direction.SELL,
            "SHORT": Direction.SELL,
        }
        if normalized not in mapping:
            raise ValueError(
                f"unsupported {self.gateway_name} direction: {value!r}"
            )
        return mapping[normalized]

    @staticmethod
    def _offset(value: Any) -> Offset:
        try:
            return Offset(str(value).upper())
        except ValueError:
            return Offset.NONE

    @staticmethod
    def _status(value: Any) -> Status:
        try:
            return Status(str(value).upper())
        except ValueError:
            return Status.UNKNOWN

    def send_order(
        self,
        symbol: str,
        price: float,
        volume: int,
        direction: Direction,
        offset: Offset,
        strategy_id: str = "",
    ) -> str:
        if refuse_if_halted(self, "place_order"):
            return ""
        if not self.connected:
            self.logger.error(
                f"{self._log_prefix} Proxy is not ready; refusing order"
            )
            return ""
        if offset is Offset.NONE:
            self.logger.error(
                f"{self._log_prefix} Order requires an explicit offset"
            )
            return ""
        if (
            self.gateway_name == GatewayName.CTP.value
            and offset in {Offset.CLOSETODAY, Offset.CLOSEYESTERDAY}
        ):
            self.logger.error(
                f"{self._log_prefix} DCE orders use CLOSE, never "
                f"{offset.value}; refusing order symbol={symbol}"
            )
            return ""
        self._require_td_enabled("place_order")
        owner = strategy_id.strip() or self.strategy_id
        client_order_id = f"{owner}-{uuid.uuid4().hex}"
        self.logger.debug(
            f"{self._log_prefix} place_order request strategy_id={owner} "
            f"client_order_id={client_order_id} symbol={symbol} "
            f"direction={direction.value} offset={offset.value} volume={volume}"
        )
        response = self._send_command(
            "place_order",
            {
                "client_id": self.client_id,
                "strategy_id": owner,
                "client_order_id": client_order_id,
                "symbol": str(symbol).strip(),
                "direction": direction.value,
                "offset": offset.value,
                "price": float(price),
                "volume": int(volume),
            },
        )
        data = self._command_data("place_order", response) or {}
        nested_order = data.get("order") or {}
        resolved_id = str(
            data.get("client_order_id")
            or nested_order.get("client_order_id")
            or client_order_id
        )
        self._client_order_ids.add(resolved_id)
        self.logger.info(
            f"{self._log_prefix} place_order accepted strategy_id={owner} "
            f"client_order_id={resolved_id} symbol={symbol}"
        )
        return resolved_id

    def cancel_order(self, order: OrderData, strategy_id: str = "") -> None:
        if refuse_if_halted(self, "cancel_order"):
            return
        self._require_td_enabled("cancel_order")
        owner = strategy_id.strip() or order.strategy_id or self.strategy_id
        payload: Dict[str, Any] = {
            "client_id": self.client_id,
            "strategy_id": owner,
        }
        if order.order_id in self._client_order_ids:
            payload["client_order_id"] = order.order_id
        else:
            payload.update(
                {
                    "order_ref": order.order_ref,
                    "order_sys_id": order.order_id,
                    "symbol": order.symbol,
                    "exchange": order.exchange,
                    "front_id": order.front_id,
                    "session_id": order.session_id,
                }
            )
        response = self._send_command("cancel_order", payload)
        data = self._command_data("cancel_order", response) or {}
        if data.get("already_terminal"):
            self.logger.warning(
                f"{self._log_prefix} idempotent cancel: order already terminal "
                f"strategy_id={owner} order_id={order.order_id} "
                f"client_order_id={data.get('client_order_id', '')} "
                f"proxy_status={data.get('status', '')} "
                f"engine_status={order.status.value.value}"
            )
            return
        if data.get("cancel_pending"):
            self.logger.info(
                f"{self._log_prefix} idempotent cancel: request already pending "
                f"strategy_id={owner} order_id={order.order_id} "
                f"client_order_id={data.get('client_order_id', '')} "
                f"proxy_status={data.get('status', '')}"
            )
            return
        self.logger.info(
            f"{self._log_prefix} cancel_order accepted strategy_id={owner} "
            f"order_id={order.order_id} client_order_id={data.get('client_order_id', '')} "
            f"order_ref={data.get('order_ref', '')} front_id={data.get('front_id', 0)} "
            f"session_id={data.get('session_id', 0)}"
        )

    def query_account(
        self,
        force_refresh: bool = True,
        max_age_ms: Optional[int] = None,
    ) -> None:
        self._require_td_enabled("get_account")
        data = self._command_data(
            "get_account",
            self._send_command(
                "get_account",
                snapshot_command_payload(force_refresh, max_age_ms),
            ),
        )
        if data:
            self.engine.put_account(self._account(data))
        self.engine.put_account_sync_done(self.gateway_name)

    def query_position(
        self,
        symbol: str = "",
        query_id: str = "",
        force_refresh: bool = True,
        max_age_ms: Optional[int] = None,
    ) -> None:
        self._require_td_enabled("get_positions")
        data = self._command_data(
            "get_positions",
            self._send_command(
                "get_positions",
                snapshot_command_payload(force_refresh, max_age_ms),
            ),
        )
        for item in data or []:
            if symbol and item.get("symbol") != symbol:
                continue
            position = self._position(item, is_query_snapshot=True)
            if position is not None:
                position.query_id = query_id
                self.engine.put_position(position)
        self.engine.put_position_query_sync_done(self.gateway_name, query_id)

    def query_order(
        self,
        symbol: str = "",
        status: Union[str, OrderQueryStatus] = OrderQueryStatus.PENDING,
        order_sys_id: str = "",
    ) -> None:
        self._require_td_enabled("get_orders")
        data = self._command_data(
            "get_orders",
            self._send_command("get_orders", {"force_refresh": True}),
        )
        try:
            requested = (
                status
                if isinstance(status, OrderQueryStatus)
                else OrderQueryStatus(str(status).lower())
            )
        except ValueError:
            self.logger.error(f"{self._log_prefix} Unsupported order query status: {status}")
            return
        for item in data or []:
            if not self._owned(item):
                continue
            order = self._order(item)
            if symbol and order.symbol != symbol:
                continue
            if order_sys_id and order_sys_id not in {
                order.order_id,
                str(item.get("order_id", "")),
            }:
                continue
            if (
                requested is OrderQueryStatus.PENDING
                and order.status.value not in PENDING_STATUSES
            ):
                continue
            if (
                requested is not OrderQueryStatus.ALL
                and requested is not OrderQueryStatus.PENDING
                and order.status.value.value.lower() != requested.value
            ):
                continue
            self.engine.put_order(order)

    def ping(self) -> bool:
        data = self._command_data("ping", self._send_command("ping")) or {}
        self._update_proxy_capabilities(data)
        return bool(data.get("ready") and data.get("database_ready"))

    def _heartbeat_loop(self) -> None:
        while not self.stop_event.wait(self.heartbeat_interval_seconds):
            try:
                if not self.ping():
                    raise RuntimeError(
                        f"{self.gateway_name} Proxy session or database is not ready"
                    )
                if not mark_session_ready(self):
                    self.logger.error(
                        f"{self._log_prefix} Heartbeat ignored: trader session halt "
                        "is latched"
                    )
                    return
            except Exception as exc:
                self.connected = False
                if gateway_trading_halted(self):
                    return
                self.logger.error(f"{self._log_prefix} Proxy heartbeat failed: {exc}")
                self._reconnect(str(exc))

    def _reconnect(self, reason: str) -> None:
        if gateway_trading_halted(self):
            self.connected = False
            self.logger.error(
                f"{self._log_prefix} Reconnect cancelled: trader session halt "
                f"is latched ({reason})"
            )
            return
        if not self.reconnect_lock.acquire(blocking=False):
            return
        try:
            while (
                not self.stop_event.is_set()
                and not gateway_trading_halted(self)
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
                    f"{self._log_prefix} Proxy reconnect attempt {self.reconnect_attempts}/"
                    f"{self.reconnect_max_attempts} in {delay}s: {reason}"
                )
                if self.stop_event.wait(delay):
                    return
                try:
                    with self.socket_lock:
                        self._close_sockets()
                        self._setup_sockets()
                    self._require_proxy_ready()
                    if not mark_session_ready(self):
                        self.logger.error(
                            f"{self._log_prefix} Reconnect aborted: trader session "
                            "halt is latched"
                        )
                        return
                    time.sleep(0.05)
                    if gateway_trading_halted(self):
                        self.connected = False
                        return
                    if self.md_enabled:
                        self._subscribe_symbols()
                    elif self.symbols:
                        self.logger.info(
                            f"{self._log_prefix} Reconnect skips subscriptions "
                            "because md_enabled=false"
                        )
                    if self.td_enabled:
                        self.query_account()
                        self.query_position()
                        self.query_order(status=OrderQueryStatus.ALL)
                        self.engine.put_trade_recovery(self.gateway_name)
                    else:
                        self.logger.info(
                            f"{self._log_prefix} Reconnect skips account, position, "
                            "order, and trade recovery because td_enabled=false"
                        )
                    self.logger.info(
                        f"{self._log_prefix} Proxy reconnect succeeded"
                    )
                    return
                except Exception as exc:
                    reason = str(exc)
                    self.logger.error(f"{self._log_prefix} Proxy reconnect failed: {exc}")
            if not self.stop_event.is_set():
                self.engine.fail_gateway(
                    self.gateway_name,
                    f"{self.gateway_name} Proxy reconnect attempts exhausted: {reason}",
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
        self.connected = False
        if self.symbols and self.command_socket is not None and self.md_enabled:
            try:
                response = self._send_command(
                    "unsubscribe_market_data",
                    {
                        "client_id": self.client_id,
                        "strategy_id": self.strategy_id,
                        "symbols": self.symbols,
                    },
                )
                self._command_data("unsubscribe_market_data", response)
            except Exception as exc:
                self.logger.warning(
                    f"{self._log_prefix} Failed to unregister Proxy subscriptions: {exc}"
                )
        self.stop_event.set()
        if (
            self.receiver_thread
            and self.receiver_thread.is_alive()
            and self.receiver_thread is not threading.current_thread()
        ):
            self.receiver_thread.join(timeout=2)
        if (
            self.heartbeat_thread
            and self.heartbeat_thread.is_alive()
            and self.heartbeat_thread is not threading.current_thread()
        ):
            self.heartbeat_thread.join(timeout=2)
        self._close_transport()
        self.logger.info(f"{self._log_prefix} Proxy connection closed")
