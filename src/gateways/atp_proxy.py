from __future__ import annotations

import json
import math
import threading
import time
import uuid
from typing import Any, Dict, Optional, Union

import zmq

from src.engine import TradingEngine
from src.gateways.capabilities import GatewayCapabilityMixin
from src.trader_session import (
    gateway_trading_halted,
    is_trader_session_halt_status,
    latch_trader_session_halt,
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


class AtpProxyGateway(GatewayCapabilityMixin):
    """ZeroMQ client for the standalone atp-proxy service."""

    def __init__(
        self,
        engine: TradingEngine,
        config: Dict[str, Any],
        gateway_name: str = GatewayName.ATP.value,
    ) -> None:
        self.engine = engine
        self.gateway_name = gateway_name
        self.logger = engine.logger

        self.host = str(config.get("ATP_PROXY_HOST", "127.0.0.1"))
        self.pub_port = int(config.get("ATP_PROXY_PUB_PORT", 5585))
        self.rep_port = int(config.get("ATP_PROXY_REP_PORT", 5586))
        self.client_id = str(
            config.get("ATP_PROXY_CLIENT_ID", "multi-market-engine")
        ).strip() or "multi-market-engine"
        self.default_strategy_id = str(
            config.get("ATP_PROXY_STRATEGY_ID", "default")
        ).strip() or "default"
        self.subscription_strategy_id = str(
            config.get("ATP_PROXY_SUBSCRIPTION_STRATEGY_ID", "market-data")
        ).strip() or "market-data"
        self.default_exchange = str(
            config.get("ATP_PROXY_DEFAULT_EXCHANGE", "")
        ).strip()
        self.symbols = self._normalize_symbols(config.get("Symbols", []))
        self.command_timeout_ms = int(
            config.get("ATP_PROXY_COMMAND_TIMEOUT_MS", 10_000)
        )
        self.heartbeat_interval_seconds = float(
            config.get("ATP_PROXY_HEARTBEAT_INTERVAL_SECONDS", 10)
        )
        self.require_ready = self._truthy(
            config.get("ATP_PROXY_REQUIRE_READY", True)
        )
        self.reconnect_max_attempts = int(
            config.get("ReconnectMaxAttempts", 5)
        )

        self.context: Optional[zmq.Context] = None
        self.sub_socket: Optional[zmq.Socket] = None
        self.command_socket: Optional[zmq.Socket] = None
        self.command_lock = threading.Lock()
        self.active = False
        self.connected = False
        self._trader_session_halted = False
        self._event_thread: Optional[threading.Thread] = None
        self._heartbeat_thread: Optional[threading.Thread] = None
        self._stop_event = threading.Event()
        self._heartbeat_failures = 0
        self._order_strategy: Dict[str, str] = {}
        self._initialize_gateway_capabilities(
            client_md_enabled=config.get("EnableMD", True),
            client_td_enabled=config.get("EnableTD", True),
        )

    @staticmethod
    def _truthy(value: Any) -> bool:
        if isinstance(value, bool):
            return value
        return str(value).strip().lower() in {"1", "true", "yes", "on", "y"}

    @staticmethod
    def _normalize_symbols(value: Any) -> list[str]:
        if isinstance(value, str):
            values = value.split(",")
        elif isinstance(value, (list, tuple, set)):
            values = value
        else:
            values = []
        return list(
            dict.fromkeys(
                str(symbol).strip()
                for symbol in values
                if str(symbol).strip()
            )
        )

    @staticmethod
    def _safe_float(value: Any, default: float = 0.0) -> float:
        try:
            parsed = float(value)
            return parsed if math.isfinite(parsed) else default
        except (TypeError, ValueError, OverflowError):
            return default

    @classmethod
    def _safe_int(cls, value: Any, default: int = 0) -> int:
        try:
            return int(cls._safe_float(value, float(default)))
        except (TypeError, ValueError, OverflowError):
            return default

    def connect(self) -> bool:
        if self.active:
            return self.connected

        self.logger.info(
            f"[{self.gateway_name}] Connecting to ATP Proxy "
            f"PUB={self.host}:{self.pub_port} REP={self.host}:{self.rep_port}"
        )
        try:
            self.context = zmq.Context()
            self.sub_socket = self.context.socket(zmq.SUB)
            self.sub_socket.setsockopt(zmq.LINGER, 0)
            self.sub_socket.connect(f"tcp://{self.host}:{self.pub_port}")
            topics = ["status.ATP", "errors.ATP"]
            if self.md_enabled:
                topics.append("marketdata.ATP.")
            if self.td_enabled:
                topics.extend(("orders.", "trades.", "account.", "positions."))
            for topic in topics:
                self.sub_socket.setsockopt_string(zmq.SUBSCRIBE, topic)

            self._connect_command_socket()
            ping_data = self.ping()
            if self.require_ready and not ping_data.get("ready", False):
                raise RuntimeError(
                    f"ATP Proxy is reachable but not ready: {ping_data}"
                )
            if not ping_data.get("database_ready", False):
                raise RuntimeError(
                    f"ATP Proxy trade database is not ready: {ping_data}"
                )

            self._subscribe_symbols()
            self.active = True
            self.connected = True
            self._stop_event.clear()
            self._heartbeat_failures = 0
            self._event_thread = threading.Thread(
                target=self._event_loop,
                name="atp-proxy-events",
                daemon=True,
            )
            self._heartbeat_thread = threading.Thread(
                target=self._heartbeat_loop,
                name="atp-proxy-heartbeat",
                daemon=True,
            )
            self._event_thread.start()
            self._heartbeat_thread.start()
            self.logger.info(
                f"[{self.gateway_name}] ATP Proxy connected; "
                f"symbols={self.symbols}"
            )
            return True
        except Exception as exc:
            self.logger.error(
                f"[{self.gateway_name}] ATP Proxy connection failed: {exc}"
            )
            self._close_sockets()
            return False

    def is_connected(self) -> bool:
        return self.connected

    def _connect_command_socket(self) -> None:
        if self.context is None:
            raise RuntimeError("ATP Proxy ZMQ context is not initialized")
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
        if self.command_socket is None:
            raise RuntimeError("ATP Proxy command socket is not connected")
        request: Dict[str, Any] = {
            "action": action,
            "request_id": uuid.uuid4().hex,
        }
        if payload:
            request.update(payload)

        with self.command_lock:
            try:
                self.command_socket.send_json(request)
                if not self.command_socket.poll(self.command_timeout_ms):
                    self._reset_command_socket_unlocked()
                    raise TimeoutError(
                        f"ATP Proxy command timed out: {action}"
                    )
                response = self.command_socket.recv_json()
            except TimeoutError:
                raise
            except Exception:
                self._reset_command_socket_unlocked()
                raise

        if response.get("status") != "ok":
            error = response.get("error")
            if isinstance(error, dict):
                message = error.get("message", str(error))
            else:
                message = str(error or "unknown error")
            raise RuntimeError(f"ATP Proxy command failed: {action}: {message}")
        return response

    def _command_data(
        self,
        action: str,
        payload: Optional[Dict[str, Any]] = None,
    ) -> Any:
        return self._send_command(action, payload).get("data")

    def ping(self) -> Dict[str, Any]:
        data = self._command_data("ping")
        if not isinstance(data, dict):
            raise TypeError("ATP Proxy ping returned invalid data")
        self._update_proxy_capabilities(data)
        return data

    def _identity(self, strategy_id: Optional[str] = None) -> Dict[str, str]:
        return {
            "client_id": self.client_id,
            "strategy_id": strategy_id or self.default_strategy_id,
        }

    def _subscribe_symbols(self) -> None:
        if not self.symbols:
            return
        self._require_md_enabled("subscribe_market_data", self.symbols)
        payload: Dict[str, Any] = {
            **self._identity(self.subscription_strategy_id),
            "symbols": self.symbols,
        }
        data = self._command_data("subscribe_market_data", payload)
        self.logger.info(
            f"[{self.gateway_name}] ATP market-data subscription: {data}"
        )

    def _unsubscribe_symbols(self) -> None:
        if not self.symbols or self.command_socket is None or not self.md_enabled:
            return
        payload: Dict[str, Any] = {
            **self._identity(self.subscription_strategy_id),
            "symbols": self.symbols,
        }
        self._command_data("unsubscribe_market_data", payload)

    def _event_loop(self) -> None:
        assert self.sub_socket is not None
        poller = zmq.Poller()
        poller.register(self.sub_socket, zmq.POLLIN)
        while not self._stop_event.is_set():
            try:
                events = dict(poller.poll(250))
                if self.sub_socket not in events:
                    continue
                frames = self.sub_socket.recv_multipart()
                if len(frames) != 2:
                    self.logger.warning(
                        f"[{self.gateway_name}] Ignoring ATP message with "
                        f"{len(frames)} frames"
                    )
                    continue
                topic = frames[0].decode("utf-8", errors="replace")
                envelope = json.loads(frames[1].decode("utf-8"))
                if not isinstance(envelope, dict):
                    continue
                self._process_event(
                    topic,
                    str(envelope.get("event", "")),
                    envelope.get("data"),
                )
            except zmq.ZMQError:
                if not self._stop_event.is_set():
                    self.logger.exception(
                        f"[{self.gateway_name}] ATP event socket failed"
                    )
            except Exception as exc:
                self.logger.error(
                    f"[{self.gateway_name}] ATP event processing failed: {exc}"
                )

    def _heartbeat_loop(self) -> None:
        while not self._stop_event.wait(self.heartbeat_interval_seconds):
            try:
                data = self.ping()
                ready = bool(data.get("ready", False))
                if self.require_ready and not ready:
                    raise RuntimeError(f"ATP Proxy is not ready: {data}")
                if not data.get("database_ready", False):
                    raise RuntimeError(f"ATP Proxy trade database is not ready: {data}")
                if gateway_trading_halted(self):
                    self.connected = False
                    self.logger.error(
                        f"[{self.gateway_name}] Heartbeat ignored: trader session "
                        "halt is latched"
                    )
                    return
                recovered = not self.connected
                self.connected = True
                self._heartbeat_failures = 0
                if recovered:
                    if gateway_trading_halted(self):
                        self.connected = False
                        return
                    self.logger.info(
                        f"[{self.gateway_name}] ATP Proxy connection recovered"
                    )
                    if self.md_enabled:
                        self._subscribe_symbols()
                    if self.td_enabled:
                        self.engine.query_account(self.gateway_name)
                        self.engine.query_position("", self.gateway_name)
                        self.engine.query_order(
                            "", gateway_name=self.gateway_name
                        )
                        self.engine.put_trade_recovery(self.gateway_name)
            except Exception as exc:
                self.connected = False
                if gateway_trading_halted(self):
                    return
                self._heartbeat_failures += 1
                self.logger.error(
                    f"[{self.gateway_name}] ATP Proxy heartbeat failed "
                    f"({self._heartbeat_failures}): {exc}"
                )
                if (
                    self.reconnect_max_attempts >= 0
                    and self._heartbeat_failures >= self.reconnect_max_attempts
                ):
                    self.engine.fail_gateway(
                        self.gateway_name,
                        "ATP Proxy heartbeat attempts exhausted",
                    )
                    return

    def _process_event(
        self,
        topic: str,
        event: str,
        data: Any,
    ) -> None:
        if event == "marketdata" and not self.md_enabled:
            return
        if event in {"order", "trade", "account", "positions"} and not self.td_enabled:
            return
        if event == "marketdata" and isinstance(data, dict):
            self._process_tick(data)
        elif event == "order" and isinstance(data, dict):
            self._process_order(data)
        elif event == "trade" and isinstance(data, dict):
            self._process_trade(data)
        elif event == "account" and isinstance(data, dict):
            self._process_account(data)
        elif event == "positions":
            positions = data if isinstance(data, list) else [data]
            for position in positions:
                if isinstance(position, dict):
                    self._process_position(position)
        elif event == "status" and isinstance(data, dict):
            status = str(data.get("status", ""))
            if gateway_trading_halted(self):
                self.connected = False
                self.logger.error(
                    f"[{self.gateway_name}] Ignoring status after trader session "
                    f"halt (halt does not clear on TD_READY): {data}"
                )
            elif is_trader_session_halt_status(status):
                latch_trader_session_halt(self, status, data)
            else:
                if status.endswith("DISCONNECTED") or status.endswith("FAILED"):
                    self.connected = False
                self.logger.info(
                    f"[{self.gateway_name}] ATP status topic={topic}: {data}"
                )
        elif topic.startswith("errors."):
            self.logger.error(f"[{self.gateway_name}] ATP error: {data}")

    def _process_tick(self, data: Dict[str, Any]) -> None:
        tick = TickData(
            symbol=str(data.get("symbol", "")),
            exchange=str(data.get("exchange", "")),
            last_price=self._safe_float(data.get("last_price")),
            volume=self._safe_int(data.get("volume")),
            open_interest=self._safe_float(data.get("open_interest")),
            upper_limit=self._safe_float(data.get("upper_limit")),
            lower_limit=self._safe_float(data.get("lower_limit")),
            update_time=str(data.get("update_time", "")),
            update_millisec=self._safe_int(data.get("update_millisec")),
            int_time=self._safe_int(data.get("int_time")),
            local_time=self._safe_int(data.get("local_time")),
            bid_price_1=self._safe_float(data.get("bid_price_1")),
            bid_volume_1=self._safe_int(data.get("bid_volume_1")),
            ask_price_1=self._safe_float(data.get("ask_price_1")),
            ask_volume_1=self._safe_int(data.get("ask_volume_1")),
            gateway_name=self.gateway_name,
        )
        if not tick.symbol:
            self.logger.warning(
                f"[{self.gateway_name}] Ignoring ATP tick without symbol"
            )
            return
        self.engine.put_tick(tick)

    @staticmethod
    def _direction(value: Any) -> Direction:
        return (
            Direction.BUY
            if str(value).upper() in {"BUY", "LONG"}
            else Direction.SELL
        )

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

    def _order_from_payload(self, data: Dict[str, Any]) -> OrderData:
        client_order_id = str(data.get("client_order_id") or "")
        order_id = client_order_id or str(
            data.get("order_id") or data.get("order_ref") or ""
        )
        strategy_id = str(
            data.get("strategy_id")
            or self._order_strategy.get(order_id)
            or ""
        )
        if order_id:
            self._order_strategy[order_id] = strategy_id
        return OrderData(
            symbol=str(data.get("symbol", "")),
            exchange=str(data.get("exchange", "")),
            order_id=order_id,
            direction=self._direction(data.get("direction")),
            offset=self._offset(data.get("offset")),
            price=self._safe_float(data.get("price")),
            volume=self._safe_int(data.get("volume")),
            traded=self._safe_int(data.get("traded")),
            status=OrderStatus(
                value=self._status(data.get("status")),
                msg=str(data.get("status_message", "")),
            ),
            order_ref=str(data.get("order_ref", "")),
            gateway_name=self.gateway_name,
            front_id=self._safe_int(data.get("front_id")),
            session_id=self._safe_int(data.get("session_id")),
            account_id=str(data.get("account_id") or ""),
            client_id=str(data.get("client_id") or ""),
            strategy_id=strategy_id,
            client_order_id=client_order_id,
            broker_order_id=str(data.get("order_id") or ""),
        )

    def _process_order(self, data: Dict[str, Any]) -> None:
        order = self._order_from_payload(data)
        self.logger.debug(
            f"[{self.gateway_name}] Mapped order owner "
            f"strategy_id={order.strategy_id or '<empty>'} "
            f"client_order_id={order.client_order_id} "
            f"broker_order_id={order.broker_order_id}"
        )
        self.engine.put_order(order)

    def _process_trade(self, data: Dict[str, Any]) -> None:
        trade = self._trade_from_payload(data)
        self.logger.debug(
            f"[{self.gateway_name}] Mapped trade owner "
            f"strategy_id={trade.strategy_id or '<empty>'} "
            f"event_id={trade.event_id} order_id={trade.order_id}"
        )
        self.engine.put_trade(trade)

    def _trade_from_payload(self, data: Dict[str, Any]) -> TradeData:
        client_order_id = str(data.get("client_order_id") or "")
        order_id = client_order_id or str(
            data.get("order_id") or data.get("order_ref") or ""
        )
        strategy_id = str(
            data.get("strategy_id")
            or self._order_strategy.get(order_id)
            or ""
        )
        if order_id:
            self._order_strategy[order_id] = strategy_id
        return TradeData(
            symbol=str(data.get("symbol", "")),
            exchange=str(data.get("exchange", "")),
            trade_id=str(data.get("trade_id", "")),
            order_id=order_id,
            direction=self._direction(data.get("direction")),
            offset=self._offset(data.get("offset")),
            price=self._safe_float(data.get("price")),
            volume=self._safe_int(data.get("volume")),
            trade_time=str(data.get("trade_time", "")),
            gateway_name=self.gateway_name,
            event_id=str(data.get("event_id") or ""),
            account_id=str(data.get("account_id") or ""),
            client_id=str(data.get("client_id") or ""),
            strategy_id=strategy_id,
            trading_day=str(data.get("trading_day") or ""),
            trade_cursor=self._safe_int(data.get("trade_cursor")),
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
            {"client_id": self.client_id, "strategy_id": strategy_id},
        ) or {}
        return int(data.get("cursor") or 0)

    def iter_persisted_trades(self, strategy_id: str, after_id: int):
        cursor = max(int(after_id), 0)
        while True:
            page = self._command_data(
                "get_trades",
                {
                    "client_id": self.client_id,
                    "strategy_id": strategy_id,
                    "after_id": cursor,
                    "limit": 500,
                },
            )
            if not isinstance(page, dict) or not isinstance(page.get("trades"), list):
                raise TypeError("ATP Proxy get_trades returned invalid data")
            page_cursor = cursor
            for item in page["trades"]:
                if not isinstance(item, dict):
                    raise TypeError("ATP Proxy get_trades returned invalid trade payload")
                trade = self._trade_from_payload(item)
                if trade.trade_cursor <= page_cursor:
                    raise RuntimeError("ATP Proxy returned non-monotonic trade cursor")
                page_cursor = trade.trade_cursor
                yield trade
            next_cursor = int(page.get("next_after_id") or cursor)
            if page["trades"] and next_cursor != page_cursor:
                raise RuntimeError("ATP Proxy page cursor does not match last trade")
            if not page.get("has_more"):
                break
            if next_cursor <= cursor:
                raise RuntimeError("ATP Proxy trade cursor did not advance")
            cursor = next_cursor

    def get_pending_orders(self, strategy_id: str) -> list[OrderData]:
        broker_rows = self._command_data("get_orders") or []
        local_rows = self._command_data(
            "get_orders",
            {
                "local_only": True,
                "strategy_only": True,
                "client_id": self.client_id,
                "strategy_id": strategy_id,
            },
        ) or []
        recovered: Dict[str, OrderData] = {}
        for item in local_rows:
            if str(item.get("client_id") or "") != self.client_id:
                continue
            order = self._order_from_payload(self._local_order_payload(item))
            if order.status.value not in {Status.TRADED, Status.CANCELLED, Status.REJECTED}:
                recovered[order.order_id] = order
        for item in broker_rows:
            order = self._order_from_payload(item)
            if order.client_id != self.client_id or order.strategy_id != strategy_id:
                continue
            if order.status.value not in {Status.TRADED, Status.CANCELLED, Status.REJECTED}:
                recovered[order.order_id] = order
        return list(recovered.values())

    def _process_account(self, data: Dict[str, Any]) -> None:
        account = AccountData(
            account_id=str(data.get("account_id", "")),
            balance=self._safe_float(data.get("balance")),
            frozen=self._safe_float(data.get("frozen")),
            available=self._safe_float(data.get("available")),
            currency=str(data.get("currency", "")),
            gateway_name=self.gateway_name,
        )
        self.engine.put_account(account)

    def _process_position(
        self,
        data: Dict[str, Any],
        *,
        is_query_snapshot: bool = False,
        query_id: str = "",
    ) -> None:
        raw_direction = str(data.get("direction", "")).upper()
        if raw_direction == "NET":
            self.logger.warning(
                f"[{self.gateway_name}] ATP net position has no side; "
                f"treating as LONG: {data}"
            )
        position = PositionData(
            symbol=str(data.get("symbol", "")),
            direction=self._direction(raw_direction),
            volume=self._safe_int(data.get("volume")),
            yesterday_volume=self._safe_int(
                data.get("yesterday_volume")
            ),
            gateway_name=self.gateway_name,
            account_id=str(data.get("account_id") or ""),
            is_query_snapshot=is_query_snapshot,
            query_id=query_id,
        )
        self.engine.put_position(position)

    def _new_client_order_id(self, strategy_id: str) -> str:
        return (
            f"{strategy_id}-{int(time.time() * 1000)}-"
            f"{uuid.uuid4().hex[:8]}"
        )

    def _exchange_for_symbol(self, symbol: str) -> str:
        if self.default_exchange:
            return self.default_exchange
        if "-" in symbol:
            return symbol.rsplit("-", 1)[-1].upper()
        return ""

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
                f"[{self.gateway_name}] ATP send_order rejected: disconnected"
            )
            return ""
        self._require_td_enabled("place_order")
        if price <= 0:
            self.logger.error(
                f"[{self.gateway_name}] ATP Proxy only accepts limit orders"
            )
            return ""
        if volume <= 0 or offset is Offset.NONE:
            self.logger.error(
                f"[{self.gateway_name}] Invalid ATP order: "
                f"volume={volume} offset={offset}"
            )
            return ""

        owner = strategy_id.strip() or self.default_strategy_id
        client_order_id = self._new_client_order_id(owner)
        payload: Dict[str, Any] = {
            **self._identity(owner),
            "client_order_id": client_order_id,
            "symbol": symbol,
            "direction": direction.value,
            "offset": offset.value,
            "price": float(price),
            "volume": int(volume),
        }
        exchange = self._exchange_for_symbol(symbol)
        if exchange:
            payload["exchange"] = exchange
        try:
            data = self._command_data("place_order", payload)
            if not isinstance(data, dict) or not (
                data.get("accepted") or data.get("duplicate")
            ):
                raise RuntimeError(f"invalid place_order response: {data}")
            self._order_strategy[client_order_id] = owner
            self.logger.info(
                f"[{self.gateway_name}] ATP place_order accepted "
                f"strategy_id={owner} client_order_id={client_order_id} "
                f"symbol={symbol}"
            )
            return client_order_id
        except Exception as exc:
            self.logger.error(
                f"[{self.gateway_name}] ATP send_order failed: {exc}"
            )
            return ""

    def cancel_order(
        self,
        order: OrderData,
        strategy_id: str = "",
    ) -> None:
        if refuse_if_halted(self, "cancel_order"):
            return
        self._require_td_enabled("cancel_order")
        owner = (
            strategy_id.strip()
            or self._order_strategy.get(order.order_id)
            or self.default_strategy_id
        )
        payload: Dict[str, Any] = {
            **self._identity(owner),
            "symbol": order.symbol,
            "exchange": order.exchange,
            "front_id": order.front_id,
            "session_id": order.session_id,
        }
        if order.order_id in self._order_strategy:
            payload["client_order_id"] = order.order_id
        else:
            payload["order_ref"] = order.order_ref
            if order.order_id and order.order_id != order.order_ref:
                payload["order_sys_id"] = order.order_id
        try:
            self._command_data("cancel_order", payload)
            self.logger.info(
                f"[{self.gateway_name}] ATP cancel_order accepted "
                f"strategy_id={owner} order_id={order.order_id}"
            )
        except Exception as exc:
            self.logger.error(
                f"[{self.gateway_name}] ATP cancel_order failed: {exc}"
            )

    def query_account(
        self,
        force_refresh: bool = True,
        max_age_ms: Optional[int] = None,
    ) -> None:
        self._require_td_enabled("get_account")
        try:
            data = self._command_data("get_account")
            if isinstance(data, dict):
                self._process_account(data)
        except Exception as exc:
            self.logger.error(
                f"[{self.gateway_name}] ATP account query failed: {exc}"
            )
        finally:
            self.engine.put_account_sync_done(self.gateway_name)

    def query_position(
        self,
        symbol: str = "",
        query_id: str = "",
        force_refresh: bool = True,
        max_age_ms: Optional[int] = None,
    ) -> None:
        self._require_td_enabled("get_positions")
        try:
            data = self._command_data("get_positions")
            positions = data if isinstance(data, list) else []
            for item in positions:
                if not isinstance(item, dict):
                    continue
                if symbol and str(item.get("symbol", "")) != symbol:
                    continue
                self._process_position(
                    item,
                    is_query_snapshot=True,
                    query_id=query_id,
                )
        except Exception as exc:
            self.logger.error(
                f"[{self.gateway_name}] ATP position query failed: {exc}"
            )
            return
        self.engine.put_position_query_sync_done(self.gateway_name, query_id)

    def query_order(
        self,
        symbol: str = "",
        status: Union[str, OrderQueryStatus] = OrderQueryStatus.PENDING,
        order_sys_id: str = "",
    ) -> None:
        self._require_td_enabled("get_orders")
        try:
            query_status = (
                status
                if isinstance(status, OrderQueryStatus)
                else OrderQueryStatus(str(status).lower())
            )
            data = self._command_data("get_orders")
            orders = data if isinstance(data, list) else []
            for item in orders:
                if not isinstance(item, dict):
                    continue
                order = self._order_from_payload(item)
                if symbol and order.symbol != symbol:
                    continue
                if order_sys_id and order.order_id != order_sys_id:
                    continue
                if (
                    query_status is not OrderQueryStatus.ALL
                    and query_status is not OrderQueryStatus.PENDING
                    and order.status.value.value.lower()
                    != query_status.value
                ):
                    continue
                if (
                    query_status is OrderQueryStatus.PENDING
                    and order.status.value
                    in {Status.TRADED, Status.CANCELLED, Status.REJECTED}
                ):
                    continue
                self.engine.put_order(order)
        except Exception as exc:
            self.logger.error(
                f"[{self.gateway_name}] ATP order query failed: {exc}"
            )

    def close(self) -> None:
        if self.command_socket is not None:
            try:
                self._unsubscribe_symbols()
            except Exception as exc:
                self.logger.warning(
                    f"[{self.gateway_name}] ATP unsubscribe failed: {exc}"
                )
        self.active = False
        self.connected = False
        self._stop_event.set()
        current = threading.current_thread()
        for thread in (self._event_thread, self._heartbeat_thread):
            if thread and thread is not current and thread.is_alive():
                thread.join(timeout=2)
        self._close_sockets()
        self.logger.info(f"[{self.gateway_name}] ATP Proxy connection closed")

    def _close_sockets(self) -> None:
        if self.sub_socket is not None:
            self.sub_socket.close(0)
            self.sub_socket = None
        if self.command_socket is not None:
            self.command_socket.close(0)
            self.command_socket = None
        if self.context is not None:
            self.context.term()
            self.context = None
