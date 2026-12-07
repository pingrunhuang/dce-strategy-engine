import json
import math
import threading
import logging
import zmq
import time
import uuid
from datetime import datetime, timezone, timedelta
from typing import Any, Dict, Optional, Union

from src.models import (
    TickData, OrderData, TradeData, Direction, Offset, 
    Status,
    OrderStatus,
    AccountData,
    PositionData,
    GatewayName,
    OrderQueryStatus,
)
from src.engine import TradingEngine
from src.trader_session import (
    engine_halted,
    gateway_trading_halted,
    is_trader_session_halt_status,
    latch_trader_session_halt,
    mark_session_ready,
    refuse_if_halted,
)
from src.gateways.capabilities import GatewayCapabilityMixin
from src.constants import (
    IB_DISPLAY_TIMEZONE_OFFSET_HOURS,
    IB_PROXY_COMMAND_TIMEOUT_MS,
    IB_PROXY_HEARTBEAT_INTERVAL_SECONDS,
    IB_PROXY_POLL_TIMEOUT_MS,
    TRUE_VALUES,
    IbAccountTag,
    IbExecutionSide,
    IbOrderType,
    IbProxyAction,
    IbProxyResponseStatus,
    IbProxyTopic,
    IbProxyTopicMode,
    IbSecurityType,
)
from src.gateways.ib_proxy_contract_registry import IbProxyContractRegistry

class IbProxyGateway(GatewayCapabilityMixin):
    def __init__(
        self,
        engine: TradingEngine,
        config: dict,
        gateway_name: str = GatewayName.IB_PROXY.value,
    ):
        self.engine = engine
        self.gateway_name = gateway_name
        self.logger = engine.logger
        
        self.zmq_host = config.get("ZMQ_HOST", "127.0.0.1")
        self.zmq_port = int(config.get("ZMQ_PORT", 5555))
        self.zmq_rep_port = int(config.get("ZMQ_REP_PORT", 5556))
        self.client_id = str(
            config.get("IB_PROXY_CLIENT_ID")
            or config.get("ClientID")
            or "multi-market-engine"
        ).strip()
        self.reconnect_max_attempts = int(config.get("ReconnectMaxAttempts", 5))
        self.reconnect_initial_delay = int(config.get("ReconnectInitialDelaySeconds", 2))
        self.reconnect_max_delay = int(config.get("ReconnectMaxDelaySeconds", 60))
        self.heartbeat_interval_seconds = int(
            config.get(
                "IB_PROXY_HEARTBEAT_INTERVAL_SECONDS",
                IB_PROXY_HEARTBEAT_INTERVAL_SECONDS,
            )
        )
        self.ping_on_connect = self._truthy(config.get("IB_PROXY_PING_ON_CONNECT", True))
        self.symbols = self._normalize_symbols(config.get("Symbols", []))
        self.contract_registry_path = config.get(
            "IB_PROXY_CONTRACT_REGISTRY_PATH",
            "data/ib_proxy_contract_registry.json",
        )
        self.refresh_contracts_on_start = self._truthy(
            config.get("IB_PROXY_REFRESH_CONTRACTS_ON_START", True)
        )
        self.topic_mode = IbProxyTopicMode(
            str(
                config.get(
                    "IB_PROXY_TOPIC_MODE",
                    IbProxyTopicMode.CON_ID.value,
                )
            ).lower()
        )
        self.contract_registry = IbProxyContractRegistry(
            self.contract_registry_path,
            logger=self.logger,
        )
        self.contract_registry.load()
        self.account_snapshots: Dict[str, Dict[str, Any]] = {}
        self._broker_order_ids: Dict[str, str] = {}
        
        self.context: Optional[zmq.Context] = None
        self.socket: Optional[zmq.Socket] = None
        self.command_socket: Optional[zmq.Socket] = None
        self.command_lock = threading.Lock()
        self.reconnect_lock = threading.Lock()
        self.thread: Optional[threading.Thread] = None
        self.heartbeat_thread: Optional[threading.Thread] = None
        self.active: bool = False
        self.connected: bool = False
        self._trader_session_halted = False
        self.reconnect_attempts: int = 0
        self._initialize_gateway_capabilities(
            client_md_enabled=config.get("EnableMD", True),
            client_td_enabled=config.get("EnableTD", True),
        )

    def connect(self) -> bool:
        self.logger.info(
            f"[{self.gateway_name}] Connecting to ZMQ Proxy at "
            f"{self.zmq_host}:{self.zmq_port} (commands: {self.zmq_rep_port})..."
        )
        
        try:
            self.context = zmq.Context()
            self.socket = self.context.socket(zmq.SUB)
            self.socket.connect(f"tcp://{self.zmq_host}:{self.zmq_port}")
            self._connect_command_socket()
            if self.ping_on_connect:
                self.ping()
            
            # Keep asynchronous portfolio events available to other consumers.
            # PositionMonitor filters them from command-query snapshots.
            for topic in self._enabled_topics():
                self.socket.setsockopt_string(zmq.SUBSCRIBE, topic.value)
            self._subscribe_configured_symbols()
            
            self.active = True
            self.connected = True
            self.reconnect_attempts = 0
            self.thread = threading.Thread(target=self._run)
            self.thread.daemon = True
            self.thread.start()
            self.heartbeat_thread = threading.Thread(target=self._heartbeat_loop)
            self.heartbeat_thread.daemon = True
            self.heartbeat_thread.start()
            
            self.logger.info(f"[{self.gateway_name}] Connected and listening for data")
            return True
        except Exception as e:
            self.logger.error(f"[{self.gateway_name}] Failed to connect: {e}")
            self.close()
            return False

    def is_connected(self) -> bool:
        return self.connected

    def _enabled_topics(self) -> list[IbProxyTopic]:
        # status.IB is independent of MD/TD filters: a trader-session
        # disconnect has to be visible even when one feed is disabled.
        topics: list[IbProxyTopic] = [IbProxyTopic.STATUS]
        if self.md_enabled:
            topics.append(IbProxyTopic.MARKET_DATA)
        if self.td_enabled:
            topics.extend(
                (
                    IbProxyTopic.ACCOUNT,
                    IbProxyTopic.PORTFOLIO,
                    IbProxyTopic.PORTFOLIO_SYNC_DONE,
                    IbProxyTopic.EXECUTIONS,
                    IbProxyTopic.ORDERS,
                )
            )
        return topics

    def _normalize_symbols(self, symbols: Any) -> list:
        if isinstance(symbols, str):
            return [s.strip() for s in symbols.split(",") if s.strip()]
        if symbols:
            return [str(s).strip() for s in symbols if str(s).strip()]
        return []

    def _truthy(self, value: Any) -> bool:
        if isinstance(value, bool):
            return value
        return str(value).lower() in TRUE_VALUES

    def _subscribe_configured_symbols(self) -> None:
        if not self.symbols:
            return
        self._require_md_enabled("subscribe_market_data", self.symbols)

        if not self.refresh_contracts_on_start:
            self.logger.info(
                f"[{self.gateway_name}] Skipping IB Proxy contract refresh on start; "
                f"using registry path={self.contract_registry_path}"
            )
            return

        action = IbProxyAction.SUBSCRIBE_MARKET_DATA
        response = self._send_command(action, {"symbols": self.symbols})
        qualified_contracts = self._command_data(action, response)
        if not qualified_contracts:
            self.logger.warning(
                f"[{self.gateway_name}] IB Proxy returned no qualified contracts for symbols={self.symbols}"
            )
            return

        updated = self.contract_registry.update_contracts(
            qualified_contracts,
            requested_symbols=self.symbols,
        )
        self.logger.info(
            f"[{self.gateway_name}] Subscribed market data via Proxy: "
            f"requested={len(self.symbols)}, qualified={len(updated)}, "
            f"registry={self.contract_registry_path}"
        )

    def close(self):
        self.active = False
        self.connected = False
        self._close_sockets()
        self.logger.info(f"[{self.gateway_name}] Connection closed")

    def _close_sockets(self):
        if self.socket:
            self.socket.close()
            self.socket = None
        if self.command_socket:
            self.command_socket.close()
            self.command_socket = None
        if self.context:
            self.context.term()
            self.context = None

    def _connect_command_socket(self) -> None:
        if not self.context:
            raise RuntimeError("ZMQ context is not initialized")

        self.command_socket = self.context.socket(zmq.REQ)
        self.command_socket.setsockopt(zmq.LINGER, 0)
        self.command_socket.connect(f"tcp://{self.zmq_host}:{self.zmq_rep_port}")

    def _reset_command_socket_unlocked(self) -> None:
        if self.command_socket:
            self.command_socket.close()
        self._connect_command_socket()

    def ping(self) -> bool:
        response = self._send_command(IbProxyAction.PING)
        if response.get("status") != IbProxyResponseStatus.SUCCESS.value:
            raise RuntimeError(f"IB Proxy ping failed: {response}")
        if not response.get("database_ready", False):
            raise RuntimeError("IB Proxy trade database is not ready")
        self._update_proxy_capabilities(response)
        return True

    def _heartbeat_loop(self) -> None:
        while self.active:
            time.sleep(self.heartbeat_interval_seconds)
            if not self.active or engine_halted(self.engine):
                self.connected = False
                return
            try:
                self.ping()
                if not mark_session_ready(self):
                    self.logger.error(
                        f"[{self.gateway_name}] Heartbeat ignored: trader session "
                        "halt is latched"
                    )
                    return
            except Exception as exc:
                self.logger.error(f"[{self.gateway_name}] heartbeat ping failed: {exc}")
                self.connected = False
                if engine_halted(self.engine):
                    return
                self._reconnect("heartbeat ping failed")

    def _reconnect(self, reason: str) -> None:
        if engine_halted(self.engine):
            self.connected = False
            self.logger.error(
                f"[{self.gateway_name}] Reconnect cancelled: trader session halt "
                f"is latched ({reason})"
            )
            return
        with self.reconnect_lock:
            while self.active and not engine_halted(self.engine) and (
                self.reconnect_max_attempts < 0
                or self.reconnect_attempts < self.reconnect_max_attempts
            ):
                self.reconnect_attempts += 1
                delay = min(
                    self.reconnect_initial_delay * (2 ** max(0, self.reconnect_attempts - 1)),
                    self.reconnect_max_delay,
                )
                self.logger.warning(
                    f"[{self.gateway_name}] reconnect attempt "
                    f"{self.reconnect_attempts}/{self.reconnect_max_attempts} "
                    f"after {delay}s: {reason}"
                )
                time.sleep(delay)
                try:
                    self._close_sockets()
                    self.context = zmq.Context()
                    self.socket = self.context.socket(zmq.SUB)
                    self.socket.connect(f"tcp://{self.zmq_host}:{self.zmq_port}")
                    self._connect_command_socket()
                    self.ping()
                    for topic in self._enabled_topics():
                        self.socket.setsockopt_string(zmq.SUBSCRIBE, topic.value)
                    if self.md_enabled:
                        self._subscribe_configured_symbols()
                    if not mark_session_ready(self):
                        self.logger.error(
                            f"[{self.gateway_name}] Reconnect aborted: trader "
                            "session halt is latched"
                        )
                        return
                    self.logger.info(f"[{self.gateway_name}] reconnect succeeded")
                    if self.td_enabled:
                        self.engine.query_account(self.gateway_name)
                        self.engine.query_position("", self.gateway_name)
                        self.engine.query_order("", gateway_name=self.gateway_name)
                        self.engine.put_trade_recovery(self.gateway_name)
                    return
                except Exception as exc:
                    self.connected = False
                    self.logger.error(f"[{self.gateway_name}] reconnect failed: {exc}")

            if engine_halted(self.engine):
                return
            self.engine.fail_gateway(
                self.gateway_name,
                (
                    f"IB Proxy reconnect attempts exhausted after "
                    f"{self.reconnect_attempts} attempts"
                ),
            )

    def _send_command(
        self,
        action: Union[str, IbProxyAction],
        payload: Optional[Dict[str, Any]] = None,
        timeout_ms: int = IB_PROXY_COMMAND_TIMEOUT_MS,
    ) -> Dict[str, Any]:
        if not self.command_socket:
            raise RuntimeError("IB Proxy command socket is not connected")

        action_value = action.value if isinstance(action, IbProxyAction) else action
        request = {"action": action_value}
        if payload:
            request.update(payload)

        with self.command_lock:
            try:
                self.command_socket.send_json(request)
                if not self.command_socket.poll(timeout_ms):
                    self._reset_command_socket_unlocked()
                    raise TimeoutError(f"IB Proxy command timed out: {action_value}")
                return self.command_socket.recv_json()
            except TimeoutError:
                raise
            except Exception:
                self._reset_command_socket_unlocked()
                raise

    def _command_data(
        self,
        action: Union[str, IbProxyAction],
        response: Dict[str, Any],
    ) -> list:
        action_value = action.value if isinstance(action, IbProxyAction) else action
        if response.get("status") != IbProxyResponseStatus.SUCCESS.value:
            message = response.get("message", "unknown error")
            raise RuntimeError(
                f"IB Proxy command failed: {action_value}: {message}"
            )

        data = response.get("data", [])
        if not isinstance(data, list):
            raise TypeError(
                f"IB Proxy command returned non-list data: {action_value}"
            )
        return data

    def _position_symbol_key(self, data: Dict[str, Any]) -> str:
        if data.get("symbol_key"):
            metadata = self._registry_metadata_from_payload(data)
            if metadata:
                return self._strategy_symbol(metadata, data)
            return data["symbol_key"]

        metadata = self._registry_metadata_from_payload(data)
        if metadata:
            return self._strategy_symbol(metadata, data)

        sec_type = data.get("secType") or data.get("sec_type")
        symbol = data.get("symbol", "")
        currency = data.get("currency")
        exchange = data.get("exchange")
        if sec_type and symbol and currency and exchange:
            if sec_type == IbSecurityType.FUTURE.value:
                return self.contract_registry.symbol_key_from_contract(data)
            return f"{sec_type}.{symbol}.{currency}.{exchange}"
        return symbol

    def _parse_order_symbol(self, symbol: str) -> Dict[str, Any]:
        parts = symbol.split(".")
        if len(parts) >= 4:
            sec_type = parts[0].upper()
            if sec_type in {
                IbSecurityType.STOCK.value,
                IbSecurityType.CRYPTO.value,
            } and len(parts) == 4:
                return {
                    "sec_type": sec_type,
                    "symbol": parts[1],
                    "currency": parts[2],
                    "exchange": parts[3],
                }
            if sec_type == IbSecurityType.CASH.value and len(parts) == 4:
                return {
                    "sec_type": sec_type,
                    "symbol": parts[1],
                    "currency": parts[2],
                    "exchange": parts[3],
                }
            if sec_type == IbSecurityType.FUTURE.value and len(parts) >= 5:
                payload = {
                    "sec_type": sec_type,
                    "symbol": parts[1],
                    "currency": parts[2],
                    "exchange": parts[3],
                    "expiry": parts[4],
                }
                optional = self._parse_optional_contract_values(parts[5:])
                payload.update(optional)
                return payload

        colon_parts = symbol.split(":")
        if symbol.startswith("FUT:") and len(colon_parts) >= 4:
            payload = {
                "sec_type": IbSecurityType.FUTURE.value,
                "symbol": colon_parts[1],
                "currency": "USD",
                "exchange": colon_parts[3],
                "expiry": colon_parts[2],
            }
            payload.update(self._parse_optional_contract_values(colon_parts[4:]))
            return payload

        if len(colon_parts) >= 3:
            ticker, expiry, exchange = colon_parts[:3]
            payload = {
                "sec_type": IbSecurityType.FUTURE.value,
                "symbol": ticker,
                "currency": "USD",
                "exchange": exchange,
                "expiry": expiry,
            }
            payload.update(self._parse_optional_contract_values(colon_parts[3:]))
            return payload

        return {
            "sec_type": IbSecurityType.STOCK.value,
            "symbol": symbol,
            "currency": "USD",
            "exchange": "SMART",
        }

    def _parse_optional_contract_values(self, values: list) -> Dict[str, Any]:
        parsed = {}
        positional = []
        for value in values:
            if "=" in value:
                key, raw_value = value.split("=", 1)
                if key == "tradingClass":
                    key = "trading_class"
                elif key == "localSymbol":
                    key = "local_symbol"
                elif key == "conId":
                    key = "con_id"
                parsed[key] = raw_value
            else:
                positional.append(value)

        if positional:
            parsed["multiplier"] = positional[0]
        if len(positional) > 1:
            parsed["trading_class"] = positional[1]
        if len(positional) > 2:
            parsed["local_symbol"] = positional[2]
        return parsed

    def _safe_float(self, value: Any, default: float = 0.0) -> float:
        try:
            result = float(value or default)
            if not math.isfinite(result):
                return default
            return result
        except (TypeError, ValueError, OverflowError):
            return default

    def _safe_int(self, value: Any, default: int = 0) -> int:
        try:
            return int(self._safe_float(value, float(default)))
        except (TypeError, ValueError, OverflowError):
            return default

    @staticmethod
    def _non_finite_tick_fields(data: Dict[str, Any]) -> Dict[str, Any]:
        invalid_fields = {}
        for field in ("last", "volume", "bid", "bidSize", "ask", "askSize"):
            value = data.get(field)
            if value is None:
                continue
            try:
                if not math.isfinite(float(value)):
                    invalid_fields[field] = value
            except (TypeError, ValueError, OverflowError):
                continue
        return invalid_fields

    def _order_symbol_key(self, data: Dict[str, Any]) -> str:
        return self._position_symbol_key(data)

    def _map_order_status(self, status: str, filled: int, remaining: int) -> Status:
        status_text = (status or "").lower()
        if filled > 0 and remaining > 0:
            return Status.PARTTRADED
        if status_text in {"filled"}:
            return Status.TRADED
        if status_text in {"cancelled", "apicancelled"}:
            return Status.CANCELLED
        if status_text in {"inactive"}:
            return Status.REJECTED
        if status_text in {"submitted"}:
            return Status.SUBMITTED
        return Status.UNKNOWN

    def _is_order_in_query(
        self,
        order: OrderData,
        status: OrderQueryStatus,
        order_sys_id: str,
    ) -> bool:
        if order_sys_id and order_sys_id not in {
            order.order_id,
            order.client_order_id,
            order.broker_order_id,
        }:
            return False

        if status == OrderQueryStatus.ALL:
            return True
        if status == OrderQueryStatus.PENDING:
            return order.status.value not in {Status.TRADED, Status.CANCELLED, Status.REJECTED}

        return order.status.value.value.lower() == status.value

    def _order_payload(
        self,
        symbol: str,
        price: float,
        volume: int,
        direction: Direction,
        offset: Offset,
        strategy_id: str = "",
        client_order_id: str = "",
    ) -> Dict[str, Any]:
        if offset in {Offset.CLOSETODAY, Offset.CLOSEYESTERDAY}:
            raise ValueError(f"IB Proxy does not support offset {offset.value}")

        if volume <= 0:
            raise ValueError("IB Proxy order volume must be positive")

        payload = self._parse_order_symbol(symbol)
        payload.update({
            "qty": volume,
            "action_type": direction.value,
            "client_id": self.client_id,
            "strategy_id": strategy_id,
            "client_order_id": client_order_id,
            "order_type": (
                IbOrderType.LIMIT.value
                if price > 0
                else IbOrderType.MARKET.value
            ),
        })
        if price > 0:
            payload["lmt_price"] = price

        metadata = self.contract_registry.lookup(symbol)
        if metadata:
            payload["con_id"] = metadata.get("conId")
            payload["symbol"] = metadata.get("symbol") or payload.get("symbol")
            payload["currency"] = metadata.get("currency") or payload.get("currency")
            payload["exchange"] = metadata.get("exchange") or payload.get("exchange")
            if metadata.get("lastTradeDateOrContractMonth"):
                payload["expiry"] = metadata["lastTradeDateOrContractMonth"]
            if metadata.get("multiplier"):
                payload["multiplier"] = metadata["multiplier"]
            if metadata.get("tradingClass"):
                payload["trading_class"] = metadata["tradingClass"]
            if metadata.get("localSymbol"):
                payload["local_symbol"] = metadata["localSymbol"]
            self.logger.info(
                f"[{self.gateway_name}] send_order resolved contract registry mapping: "
                f"symbol={symbol}, conId={payload.get('con_id')}, topic={metadata.get('topic')}"
            )
        else:
            self.logger.warning(
                f"[{self.gateway_name}] send_order has no contract registry mapping for symbol={symbol}; "
                "falling back to parsed contract fields"
            )
        return payload

    def _run(self):
        while self.active:
            try:
                # Use a timeout so we can check self.active
                if self.socket.poll(IB_PROXY_POLL_TIMEOUT_MS):
                    self._handle_pub_message(self.socket.recv_string())
            except Exception as e:
                self.logger.error(f"[{self.gateway_name}] Error in ZMQ loop: {e}")
                self.connected = False
                self._reconnect("ZMQ receive loop error")

    def _handle_pub_message(self, message: str) -> None:
        """Dispatch one IB PUB frame: ``topic {json}``.

        ``status.IB`` carries a flat object (gateway_name, ib_connected,
        md_enabled, td_enabled, reason, optional status). That object is
        the status payload; it is not wrapped in a CTP event envelope.
        """
        topic, data_json = message.split(" ", 1)
        data = json.loads(data_json)
        if topic == IbProxyTopic.STATUS.value:
            self._process_status(data)
            return
        if self.md_enabled and topic.startswith(IbProxyTopic.MARKET_DATA.value):
            self._process_tick(topic, data)
        elif self.td_enabled and topic.startswith(IbProxyTopic.ACCOUNT.value):
            self._process_account(data)
        elif self.td_enabled and topic.startswith(IbProxyTopic.PORTFOLIO.value):
            self._process_position(data)
        elif self.td_enabled and topic.startswith(IbProxyTopic.PORTFOLIO_SYNC_DONE.value):
            self.logger.info(f"[{self.gateway_name}] 收到 Proxy 持仓同步完成信号")
            self.engine.put_position_sync_done(self.gateway_name)
        elif self.td_enabled and topic.startswith(IbProxyTopic.EXECUTIONS.value):
            self._process_execution(data)
        elif self.td_enabled and topic.startswith(IbProxyTopic.ORDERS.value):
            self._process_order(data)

    def _process_status(self, data: Any) -> None:
        if not isinstance(data, dict):
            self.logger.error(
                f"[{self.gateway_name}] Ignoring status.IB payload that is not "
                f"an object: {data!r}"
            )
            return
        status = str(data.get("status", "")).strip().upper()
        if gateway_trading_halted(self):
            self.connected = False
            self.logger.error(
                f"[{self.gateway_name}] Ignoring status after trader session halt "
                f"(halt does not clear on reconnect): {data}"
            )
            return
        if is_trader_session_halt_status(status):
            latch_trader_session_halt(self, status, data)
            return
        self.logger.info(
            f"[{self.gateway_name}] IB status topic={IbProxyTopic.STATUS.value}: {data}"
        )

    def _process_tick(self, topic: str, data: Dict[str, Any]):
        try:
            symbol_key = self._tick_symbol_key(topic, data)
            if symbol_key is None:
                return
            invalid_fields = self._non_finite_tick_fields(data)
            if invalid_fields:
                self.logger.error(
                    f"[{self.gateway_name}] Skipping tick with non-finite values "
                    f"topic={topic} invalid_fields={invalid_fields} payload={data}"
                )
                return

            # Parse time from proxy (ISO 8601)
            time_str = data.get('time', '')
            exchange_timestamp = 0
            int_time = 0
            if time_str:
                try:
                    # '2026-05-29T15:28:38.434171+00:00'
                    dt = datetime.fromisoformat(time_str)
                    
                    # Ensure dt is timezone-aware (default to UTC if not specified)
                    if dt.tzinfo is None:
                        dt = dt.replace(tzinfo=timezone.utc)
                    
                    # 1. Store absolute epoch ms (This is globally unique and unaffected by TZ)
                    exchange_timestamp = int(dt.timestamp() * 1000)
                    
                    # 2. Convert to UTC+8 for human-readable int_time (HHMMSSmmm)
                    china_tz = timezone(
                        timedelta(hours=IB_DISPLAY_TIMEZONE_OFFSET_HOURS)
                    )
                    dt_china = dt.astimezone(china_tz)
                    
                    ms_part = int(dt_china.microsecond / 1000)
                    int_time = int(f"{dt_china.hour:02d}{dt_china.minute:02d}{dt_china.second:02d}{ms_part:03d}")
                except Exception as e:
                    self.logger.warning(f"[{self.gateway_name}] Failed to parse tick time '{time_str}': {e}")

            tick = TickData(
                symbol=symbol_key,
                exchange=data.get('exchange', 'IB'),
                last_price=self._safe_float(data.get('last')),
                volume=self._safe_int(data.get('volume')),
                open_interest=0.0,
                upper_limit=0.0,
                lower_limit=0.0,
                update_time=time_str,
                update_millisec=exchange_timestamp,
                int_time=int_time,
                local_time=int(time.time() * 1000),
                bid_price_1=self._safe_float(data.get('bid')),
                bid_volume_1=self._safe_int(data.get('bidSize')),
                ask_price_1=self._safe_float(data.get('ask')),
                ask_volume_1=self._safe_int(data.get('askSize')),
                gateway_name=self.gateway_name,
            )
            self.engine.put_tick(tick)
        except Exception as e:
            self.logger.error(f"[{self.gateway_name}] Error processing tick: {e}")

    def _tick_symbol_key(
        self,
        topic: str,
        data: Dict[str, Any],
    ) -> Optional[str]:
        topic_con_id = None
        topic_prefix = f"{IbProxyTopic.MARKET_DATA.value}IB."
        if topic.startswith(topic_prefix):
            topic_con_id = topic[len(topic_prefix):].split(".", 1)[0]

        payload_con_id = data.get("conId") or data.get("con_id")
        if (
            topic_con_id not in (None, "")
            and payload_con_id not in (None, "")
            and str(topic_con_id) != str(payload_con_id)
        ):
            self.logger.warning(
                f"[{self.gateway_name}] Ignoring market data with conflicting conIds: "
                f"topic={topic}, topic_conId={topic_con_id}, "
                f"payload_conId={payload_con_id}"
            )
            return None

        con_id = topic_con_id or payload_con_id
        metadata = self.contract_registry.lookup_by_con_id(con_id)
        if not metadata:
            self.logger.warning(
                f"[{self.gateway_name}] Ignoring market data for unregistered conId: "
                f"topic={topic}, conId={con_id}, "
                f"payload_symbol={data.get('symbol')}, "
                f"payload_symbol_key={data.get('symbol_key')}"
            )
            return None

        return self._strategy_symbol(metadata, data)

    def _strategy_symbol(
        self,
        metadata: Dict[str, Any],
        data: Optional[Dict[str, Any]] = None,
    ) -> str:
        payload = data or {}
        return (
            metadata.get("request_symbol")
            or payload.get("request_symbol")
            or metadata.get("symbol_key")
            or payload.get("symbol_key")
            or payload.get("symbol", "")
        )

    def _registry_metadata_from_payload(
        self,
        data: Dict[str, Any],
        topic: str = "",
    ) -> Optional[Dict[str, Any]]:
        con_id = data.get("conId") or data.get("con_id")
        if con_id:
            metadata = self.contract_registry.lookup_by_con_id(con_id)
            if metadata:
                return metadata

        if data.get("symbol_key"):
            metadata = self.contract_registry.lookup(data["symbol_key"])
            if metadata:
                return metadata

        if con_id or data.get("symbol_key"):
            return self.contract_registry.register_runtime_contract(data, topic=topic)
        return None

    def _process_account(self, data: Dict[str, Any], emit: bool = True):
        # Data format: {'account': account, 'tag': tag, 'value': value, 'currency': currency}
        try:
            tag = data.get('tag', '')
            if tag not in {
                IbAccountTag.NET_LIQUIDATION.value,
                IbAccountTag.AVAILABLE_FUNDS.value,
            }:
                return None

            account_id = data.get('account', '')
            currency = str(data.get("currency", "USD")).upper()
            key = f"{account_id}|{currency}"
            snapshot = self.account_snapshots.setdefault(
                key,
                {
                    "account_id": account_id,
                    "currency": currency,
                    "balance": None,
                    "available": 0.0,
                },
            )
            value = float(data.get('value', 0.0))
            if tag == IbAccountTag.NET_LIQUIDATION.value:
                snapshot["balance"] = value
            elif tag == IbAccountTag.AVAILABLE_FUNDS.value:
                snapshot["available"] = value

            if emit:
                self._emit_account_snapshot(key)
            return key
        except Exception as e:
            self.logger.error(f"[{self.gateway_name}] Error processing account: {e}")
            return None

    def _emit_account_snapshot(self, key: str) -> None:
        snapshot = self.account_snapshots.get(key)
        if not snapshot or snapshot["balance"] is None:
            return

        account_data = AccountData(
            account_id=snapshot["account_id"],
            balance=float(snapshot["balance"]),
            frozen=0.0,
            available=float(snapshot["available"]),
            gateway_name=self.gateway_name,
            currency=snapshot["currency"],
        )
        self.engine.put_account(account_data)

    def _process_position(
        self,
        data: Dict[str, Any],
        *,
        is_query_snapshot: bool = False,
        query_id: str = "",
    ):
        # Data format: {'account': account, 'symbol': symbol, 'position': position, 'avgCost': avgCost}
        try:
            pos = float(data.get('position', 0))
            position_data = PositionData(
                symbol=self._position_symbol_key(data),
                direction=Direction.BUY if pos >= 0 else Direction.SELL,
                volume=int(abs(pos)),
                yesterday_volume=0,
                gateway_name=self.gateway_name,
                account_id=str(data.get('account_id') or data.get('account') or ''),
                is_query_snapshot=is_query_snapshot,
                query_id=query_id,
            )
            self.engine.put_position(position_data)
        except Exception as e:
            self.logger.error(f"[{self.gateway_name}] Error processing position: {e}")

    def _execution_trade(self, data: Dict[str, Any]) -> TradeData:
        exec_info = data.get('execution', {})
        client_order_id = str(
            data.get('client_order_id')
            or exec_info.get('orderRef')
            or ''
        )
        broker_order_id = str(
            data.get('order_id') or exec_info.get('orderId') or ''
        )
        return TradeData(
            symbol=self._position_symbol_key(data),
            exchange=exec_info.get('exchange', 'IB'),
            trade_id=exec_info.get('execId', ''),
            order_id=client_order_id or broker_order_id,
            direction=(
                Direction.BUY
                if exec_info.get('side') == IbExecutionSide.BOUGHT.value
                else Direction.SELL
            ),
            offset=Offset.NONE,
            price=float(exec_info.get('price', 0.0)),
            volume=int(exec_info.get('shares', 0)),
            trade_time=exec_info.get('time', ''),
            gateway_name=self.gateway_name,
            event_id=str(data.get('event_id') or ''),
            account_id=str(data.get('account_id') or data.get('account') or ''),
            client_id=str(data.get('client_id') or ''),
            strategy_id=str(data.get('strategy_id') or ''),
            trading_day=str(data.get('trading_day') or ''),
            trade_cursor=self._safe_int(data.get('trade_cursor')),
        )

    def _recovery_command_data(
        self,
        action: IbProxyAction,
        payload: Dict[str, Any],
    ) -> Any:
        response = self._send_command(action, payload)
        if response.get("status") != IbProxyResponseStatus.SUCCESS.value:
            raise RuntimeError(
                f"IB Proxy command failed: {action.value}: "
                f"{response.get('message', 'unknown error')}"
            )
        return response.get("data")

    def get_latest_trade_cursor(self, strategy_id: str) -> int:
        data = self._recovery_command_data(
            IbProxyAction.GET_TRADE_CURSOR,
            {"client_id": self.client_id, "strategy_id": strategy_id},
        ) or {}
        return int(data.get("cursor") or 0)

    def iter_persisted_trades(self, strategy_id: str, after_id: int):
        cursor = max(int(after_id), 0)
        while True:
            page = self._recovery_command_data(
                IbProxyAction.GET_TRADES,
                {
                    "client_id": self.client_id,
                    "strategy_id": strategy_id,
                    "after_id": cursor,
                    "limit": 500,
                },
            )
            if not isinstance(page, dict) or not isinstance(page.get("trades"), list):
                raise TypeError("IB Proxy get_trades returned invalid data")
            page_cursor = cursor
            for item in page["trades"]:
                if not isinstance(item, dict):
                    raise TypeError("IB Proxy get_trades returned invalid trade payload")
                trade = self._execution_trade(item)
                if trade.trade_cursor <= page_cursor:
                    raise RuntimeError("IB Proxy returned non-monotonic trade cursor")
                page_cursor = trade.trade_cursor
                yield trade
            next_cursor = int(page.get("next_after_id") or cursor)
            if page["trades"] and next_cursor != page_cursor:
                raise RuntimeError("IB Proxy page cursor does not match last trade")
            if not page.get("has_more"):
                break
            if next_cursor <= cursor:
                raise RuntimeError("IB Proxy trade cursor did not advance")
            cursor = next_cursor

    def get_pending_orders(self, strategy_id: str) -> list[OrderData]:
        action = IbProxyAction.GET_ORDERS
        response = self._send_command(action)
        recovered: list[OrderData] = []
        for item in self._command_data(action, response):
            order = self._process_order(item, emit=False)
            if order is None:
                continue
            if order.client_id != self.client_id or order.strategy_id != strategy_id:
                continue
            if self._is_order_in_query(order, OrderQueryStatus.PENDING, ""):
                recovered.append(order)
        return recovered

    def _process_execution(self, data: Dict[str, Any]):
        # Data format: {'account': account, 'symbol': symbol, 'execution': {...}, 'commission': {...}}
        try:
            trade = self._execution_trade(data)
            self.logger.debug(
                f"[{self.gateway_name}] Mapped execution owner "
                f"strategy_id={trade.strategy_id or '<empty>'} "
                f"event_id={trade.event_id} order_id={trade.order_id}"
            )
            self.engine.put_trade(trade)
        except Exception as e:
            self.logger.error(f"[{self.gateway_name}] Error processing execution: {e}")

    def _process_order(self, data: Dict[str, Any], emit: bool = True) -> Optional[OrderData]:
        try:
            filled = self._safe_int(data.get("filled", 0))
            remaining = self._safe_int(data.get("remaining", 0))
            total_quantity = self._safe_int(data.get("totalQuantity", filled + remaining))
            status_text = data.get("status", "")
            status_value = self._map_order_status(status_text, filled, remaining)
            client_order_id = str(
                data.get("client_order_id") or data.get("orderRef") or ""
            )
            broker_order_id = str(
                data.get("broker_order_id")
                or data.get("order_id")
                or data.get("orderId")
                or ""
            )
            order_id = client_order_id or broker_order_id

            order = OrderData(
                symbol=self._order_symbol_key(data),
                exchange=data.get("exchange", "IB"),
                order_id=order_id,
                direction=(
                    Direction.BUY
                    if data.get("action") == Direction.BUY.value
                    else Direction.SELL
                ),
                offset=Offset.NONE,
                price=self._safe_float(data.get("price") or data.get("lmtPrice") or data.get("avgFillPrice")),
                volume=total_quantity,
                traded=filled,
                status=OrderStatus(value=status_value, msg=status_text),
                order_ref=str(data.get("orderRef") or order_id),
                gateway_name=self.gateway_name,
                account_id=str(data.get("account_id") or data.get("account") or ""),
                client_id=str(data.get("client_id") or ""),
                strategy_id=str(data.get("strategy_id") or ""),
                client_order_id=client_order_id,
                broker_order_id=broker_order_id,
            )
            if emit:
                self.logger.debug(
                    f"[{self.gateway_name}] Mapped order owner "
                    f"strategy_id={order.strategy_id or '<empty>'} "
                    f"client_order_id={order.client_order_id} "
                    f"broker_order_id={order.broker_order_id}"
                )
                self.engine.put_order(order)
            return order
        except Exception as e:
            self.logger.error(f"[{self.gateway_name}] Error processing order: {e}")
            return None

    def send_order(
        self,
        symbol: str,
        price: float,
        volume: int,
        direction: Direction,
        offset: Offset,
        strategy_id: str = "",
    ) -> str:
        try:
            if refuse_if_halted(self, "place_order"):
                return ""
            self._require_td_enabled("place_order")
            if not strategy_id.strip():
                raise ValueError("IB Proxy order requires strategy_id")
            client_order_id = f"ib-{uuid.uuid4().hex}"
            payload = self._order_payload(
                symbol,
                price,
                volume,
                direction,
                offset,
                strategy_id=strategy_id,
                client_order_id=client_order_id,
            )
            response = self._send_command(IbProxyAction.PLACE_ORDER, payload)
            if response.get("status") != IbProxyResponseStatus.SUCCESS.value:
                self.logger.error(f"[{self.gateway_name}] send_order failed: {response}")
                return ""

            broker_order_id = response.get("broker_order_id") or response.get("order_id")
            resolved_client_order_id = str(
                response.get("client_order_id") or client_order_id
            )
            if broker_order_id is None:
                self.logger.error(f"[{self.gateway_name}] send_order response missing order_id: {response}")
                return ""
            self._broker_order_ids[resolved_client_order_id] = str(broker_order_id)
            if response.get("duplicate"):
                self.logger.warning(
                    f"[{self.gateway_name}] place_order returned existing order "
                    f"strategy_id={strategy_id} "
                    f"client_order_id={resolved_client_order_id} "
                    f"broker_order_id={broker_order_id}"
                )
            else:
                self.logger.info(
                    f"[{self.gateway_name}] place_order accepted "
                    f"strategy_id={strategy_id} "
                    f"client_order_id={resolved_client_order_id} "
                    f"broker_order_id={broker_order_id} symbol={symbol}"
                )
            return resolved_client_order_id
        except Exception as e:
            self.logger.error(f"[{self.gateway_name}] send_order failed: {e}")
            return ""

    def cancel_order(self, order: OrderData, strategy_id: str = "") -> None:
        try:
            if refuse_if_halted(self, "cancel_order"):
                return
            self._require_td_enabled("cancel_order")
            owner = strategy_id.strip() or order.strategy_id
            response = self._send_command(
                IbProxyAction.CANCEL_ORDER,
                {
                    "client_id": self.client_id,
                    "strategy_id": owner,
                    "client_order_id": order.client_order_id or order.order_id,
                    "broker_order_id": (
                        order.broker_order_id
                        or self._broker_order_ids.get(order.order_id, "")
                    ),
                },
            )
            if response.get("status") != IbProxyResponseStatus.SUCCESS.value:
                self.logger.error(f"[{self.gateway_name}] cancel_order failed: {response}")
            else:
                self.logger.info(
                    f"[{self.gateway_name}] cancel_order accepted "
                    f"strategy_id={owner} order_id={order.order_id} "
                    f"broker_order_id={order.broker_order_id or self._broker_order_ids.get(order.order_id, '')}"
                )
        except Exception as e:
            self.logger.error(f"[{self.gateway_name}] cancel_order failed: {e}")

    def query_account(
        self,
        force_refresh: bool = True,
        max_age_ms: Optional[int] = None,
    ) -> None:
        self.logger.info(f"[{self.gateway_name}] query_account invoked. Requesting account snapshot from Proxy.")
        try:
            self._require_td_enabled("get_account")
            action = IbProxyAction.GET_ACCOUNT
            response = self._send_command(action)
            updated_keys = []
            for account_item in self._command_data(action, response):
                key = self._process_account(account_item, emit=False)
                if key and key not in updated_keys:
                    updated_keys.append(key)
            for key in updated_keys:
                self._emit_account_snapshot(key)
        except Exception as e:
            self.logger.error(f"[{self.gateway_name}] query_account failed: {e}")
        finally:
            self.engine.put_account_sync_done(self.gateway_name)

    def query_position(
        self,
        symbol: str = "",
        query_id: str = "",
        force_refresh: bool = True,
        max_age_ms: Optional[int] = None,
    ) -> None:
        self.logger.info(f"[{self.gateway_name}] query_position invoked. Requesting position snapshot from Proxy.")
        try:
            self._require_td_enabled("get_positions")
            action = IbProxyAction.GET_POSITIONS
            response = self._send_command(action)
            for position_item in self._command_data(action, response):
                if symbol and self._position_symbol_key(position_item) != symbol:
                    continue
                self._process_position(
                    position_item,
                    is_query_snapshot=True,
                    query_id=query_id,
                )
        except Exception as e:
            self.logger.error(f"[{self.gateway_name}] query_position failed: {e}")
            return
        self.engine.put_position_query_sync_done(self.gateway_name, query_id)

    def query_order(
        self,
        symbol: str = "",
        status: Union[str, OrderQueryStatus] = OrderQueryStatus.PENDING,
        order_sys_id: str = "",
    ) -> None:
        self.logger.info(f"[{self.gateway_name}] query_order invoked. Requesting order snapshot from Proxy.")
        try:
            self._require_td_enabled("get_orders")
            query_status = (
                status
                if isinstance(status, OrderQueryStatus)
                else OrderQueryStatus(status.lower())
            )
            action = IbProxyAction.GET_ORDERS
            response = self._send_command(action)
            for order_item in self._command_data(action, response):
                order = self._process_order(order_item, emit=False)
                if not order:
                    continue
                if symbol and order.symbol != symbol:
                    continue
                if not self._is_order_in_query(
                    order,
                    query_status,
                    order_sys_id,
                ):
                    continue
                self.engine.put_order(order)
        except Exception as e:
            self.logger.error(f"[{self.gateway_name}] query_order failed: {e}")
