import os
from decimal import Decimal, InvalidOperation
from queue import Queue, Empty
from threading import Lock, Thread
from typing import Dict, Any, Optional, Tuple, Set, Union

from src.models import (
    TickData,
    OrderData,
    TradeData,
    Direction,
    Offset,
    AccountData,
    PositionData,
    EngineEventType,
    GatewayName,
    OrderQueryStatus,
)
from src.strategies.strategy_manager import StrategyManager
from src.trading_day import TradingDayError, normalize_trading_day
from src.errors import PositionFileMissingError
from src.trader_session import abort_gateway_retries
from src.logger import ENGINE_LOGGER
from src.app.web_server import start_web_server


def _snapshot_query_kwargs(
    force_refresh: bool = True,
    max_age_ms: Optional[int] = None,
) -> Dict[str, Any]:
    kwargs: Dict[str, Any] = {}
    if not force_refresh:
        kwargs["force_refresh"] = False
    if max_age_ms is not None:
        kwargs["max_age_ms"] = max_age_ms
    return kwargs

class TradingEngine:
    def __init__(self, strategies_dir: str = "src/strategies/impl"):
        self.active: bool = False
        self.event_queue: Queue[Tuple[EngineEventType, Any]] = Queue()
        self.main_thread: Optional[Thread] = None
        
        # 策略管理
        self.strategy_manager: StrategyManager = StrategyManager(self, strategies_dir)
        
        # 接口管理 (Gateways)
        self.gateways: Dict[str, Any] = {}
        self.synced_accounts: Set[str] = set()
        self.synced_positions: Set[str] = set()
        self.accounts_synced: bool = False
        self.positions_synced: bool = False
        self.all_synced: bool = False
        self.symbol_tick_size_map: Dict[str, Decimal] = {}
        self.startup_failed: bool = False
        self.startup_error: Optional[Exception] = None
        self.exit_code: int = 0
        self.fatal_error: Optional[str] = None
        # Terminal trader-session halt. Never cleared by a later TD_READY.
        self.halted: bool = False
        self._halt_lock = Lock()
        self.trading_day: str = ""
        self.exchange_trading_day: str | None = None
        self.trade_event_counts: Dict[str, int] = {}
        
        self.logger = ENGINE_LOGGER

    def add_gateway(
        self,
        gateway_name: Union[str, GatewayName],
        gateway_instance: Any,
    ) -> None:
        name = gateway_name.value if isinstance(gateway_name, GatewayName) else gateway_name
        self.gateways[name] = gateway_instance

    def fail_gateway(self, gateway_name: str, reason: str) -> None:
        self.fatal_error = (
            f"[Engine] FATAL gateway reconnect exhausted: "
            f"gateway={gateway_name} reason={reason}"
        )
        self.exit_code = -1
        self.active = False
        self.logger.error(self.fatal_error)

    def halt_trader_session(self, gateway_name: str, reason: str) -> None:
        """Hard-stop after a trader session disconnect or not-ready status.

        The halt is terminal for this process. A later TD_CONNECTED / TD_READY
        must not resume strategies or order submission; an operator restarts
        the engine after the session is healthy again.
        """
        with self._halt_lock:
            if self.halted:
                self.logger.error(
                    "[Engine] trader session halt already latched; "
                    f"ignoring gateway={gateway_name} reason={reason}"
                )
                return
            self.halted = True
            self.fatal_error = (
                "[Engine] FATAL trader session halt: "
                f"gateway={gateway_name} reason={reason}. "
                "Trading will not resume on TD_READY; restart the process manually."
            )
            self.exit_code = -1
            self.active = False
        self.logger.error(self.fatal_error)
        self._cancel_pending_gateway_retries()
        try:
            self.strategy_manager.stop_all()
        except Exception:
            self.logger.exception(
                "[Engine] failed to stop strategies during trader session halt"
            )

    def _cancel_pending_gateway_retries(self) -> None:
        self.logger.error(
            "[Engine] cancelling pending gateway reconnect retries "
            "after trader session halt"
        )
        for gateway_name, gateway in list(self.gateways.items()):
            try:
                abort_gateway_retries(gateway)
            except Exception:
                self.logger.exception(
                    "[Engine] failed to cancel gateway retries: "
                    f"{gateway_name}"
                )

    def register_symbol_tick_size(self, symbol: str, tick_size: Any) -> None:
        try:
            parsed_tick_size = Decimal(str(tick_size))
        except (InvalidOperation, ValueError):
            self.logger.error(
                f"[Engine] tick_size 配置无效: symbol={symbol}, tick_size={tick_size!r}"
            )
            return

        if parsed_tick_size <= 0:
            self.logger.error(
                f"[Engine] tick_size 配置无效: symbol={symbol}, tick_size={tick_size!r}"
            )
            return

        existing = self.symbol_tick_size_map.get(symbol)
        if existing is not None and existing != parsed_tick_size:
            self.logger.error(
                f"[Engine] symbol={symbol} tick_size 配置冲突: "
                f"existing={existing}, incoming={parsed_tick_size}; 保留 existing"
            )
            return

        self.symbol_tick_size_map[symbol] = parsed_tick_size

    def _is_valid_tick_price(self, symbol: str, price: float) -> bool:
        tick_size = self.symbol_tick_size_map.get(symbol)
        if tick_size is None or price == 0:
            return True

        try:
            decimal_price = Decimal(str(price))
        except (InvalidOperation, ValueError):
            self.logger.error(
                f"[Engine] send_order 错误: price 无法转换为 Decimal: "
                f"symbol={symbol}, price={price!r}"
            )
            return False

        return decimal_price % tick_size == 0

    def start(self, config_ini: Any = None) -> None:
        """启动引擎"""
        if self.active:
            return
            
        self.logger.info("正在启动交易引擎...")
        self.active = True

        # 1. 加载策略并初始化基础信息
        self.strategy_manager.load_strategies(config_ini)
        self._validate_strategy_gateway_capabilities()
        
        # 2. 启动事件循环线程
        self.main_thread = Thread(target=self._run_event_loop)
        self.main_thread.daemon = True
        self.main_thread.start()
        self.logger.info("事件循环已启动")

        # 3. 主动发起所有活跃接口的资金同步查询
        account_sync_gateways = self._account_sync_gateway_names()
        if not account_sync_gateways:
            self.logger.warning(
                "[Engine] 没有启用 TD 的接口，跳过初始资金同步"
            )
            self.accounts_synced = True
            self.positions_synced = True
            self.all_synced = True
            self._handle_all_synced()
        else:
            for gw_name in account_sync_gateways:
                self.logger.info(f"[Engine] 正在发起接口 {gw_name} 的初始资金同步查询...")
                self.query_account(gw_name)

    def _account_sync_gateway_names(self) -> Set[str]:
        return {
            gateway_name
            for gateway_name, gateway in self.gateways.items()
            if getattr(gateway, "td_enabled", True) is not False
        }

    def _validate_strategy_gateway_capabilities(self) -> None:
        for strategy in self.strategy_manager.strategies.values():
            for gateway_name in strategy.md_gateways():
                gateway = self.gateways.get(gateway_name)
                if gateway is None or getattr(gateway, "md_enabled", True) is not False:
                    continue
                symbols = [
                    symbol
                    for symbol, route in strategy.instrument_routes.items()
                    if route.md.gateway == gateway_name
                ]
                message = (
                    "strategy MD gateway capability mismatch: "
                    f"strategy={strategy.strategy_name} gateway={gateway_name} "
                    f"symbols={symbols} md_enabled=false"
                )
                self.logger.error(f"[Engine] {message}")
                self.active = False
                self.startup_failed = True
                error = RuntimeError(message)
                self.startup_error = error
                raise error

            for gateway_name in strategy.gateways():
                gateway = self.gateways.get(gateway_name)
                if gateway is None or getattr(gateway, "td_enabled", True) is not False:
                    continue
                symbols = strategy.symbols(gateway_name)
                message = (
                    "strategy TD gateway capability mismatch: "
                    f"strategy={strategy.strategy_name} gateway={gateway_name} "
                    f"symbols={symbols} td_enabled=false"
                )
                self.logger.error(f"[Engine] {message}")
                self.active = False
                self.startup_failed = True
                error = RuntimeError(message)
                self.startup_error = error
                raise error

    def _handle_all_synced(self) -> None:
        """所有接口同步完成后触发的逻辑"""
        self.logger.info(
            "[Engine] 所有活跃接口资金同步完成，开始加载仓位"
        )
        initialized_strategies = []
        try:
            for strategy in self.strategy_manager.strategies.values():
                strategy.load_positions()
                strategy.is_on_position = True
                strategy.on_init()
                initialized_strategies.append(strategy)

            for strategy in initialized_strategies:
                for gateway_name in strategy.gateways():
                    self._recover_strategy_gateway(
                        strategy,
                        gateway_name,
                        rebaseline=True,
                    )

            for strategy in initialized_strategies:
                strategy.on_start()
        except PositionFileMissingError as e:
            self.active = False
            self.all_synced = False
            self.startup_failed = True
            self.startup_error = e
            self.logger.error(
                f"[Engine] 策略仓位文件缺失，已生成模板并中止启动: {e}"
            )
            return
        except Exception as e:
            self.active = False
            self.all_synced = False
            self.startup_failed = True
            self.startup_error = e
            self.logger.exception(f"[Engine] 策略初始化失败，已中止启动: {e}")
            return

        self.logger.info("[Engine] 所有策略已完成初始化并启动")

    def _recover_strategy_gateway(
        self,
        strategy: Any,
        gateway_name: str,
        *,
        rebaseline: bool = False,
    ) -> None:
        gateway = self.gateways.get(gateway_name)
        if gateway is None:
            raise RuntimeError(
                f"strategy={strategy.strategy_name} configured unavailable "
                f"gateway={gateway_name}"
            )

        get_latest_cursor = getattr(gateway, "get_latest_trade_cursor", None)
        if not callable(get_latest_cursor):
            raise RuntimeError(
                f"gateway={gateway_name} does not implement recovery interface"
            )

        stored_cursor = strategy.get_trade_cursor(gateway_name)
        if rebaseline:
            previous_cursor = stored_cursor
            baseline_cursor = int(get_latest_cursor(strategy.strategy_name))
            strategy.set_trade_cursor(gateway_name, baseline_cursor)
            stored_cursor = baseline_cursor
            self.logger.info(
                f"[Engine] reset trade cursor baseline from authoritative positions.json "
                f"strategy={strategy.strategy_name} gateway={gateway_name} "
                f"previous_cursor={previous_cursor} "
                f"cursor={baseline_cursor}"
            )
        elif stored_cursor is None:
            raise RuntimeError(
                f"missing trade cursor during reconnect strategy={strategy.strategy_name} "
                f"gateway={gateway_name}"
            )
        else:
            # Skip persisted-fill replay so positions.json remains the source of
            # truth. Advance the cursor past any fills that occurred while the
            # engine was disconnected; those fills must be reflected in the file
            # by the operator if the strategy position should change.
            latest_cursor = int(get_latest_cursor(strategy.strategy_name))
            if latest_cursor > int(stored_cursor):
                self.logger.info(
                    f"[Engine] skip persisted trade replay "
                    f"strategy={strategy.strategy_name} gateway={gateway_name} "
                    f"stored_cursor={stored_cursor} latest_cursor={latest_cursor}"
                )
                strategy.set_trade_cursor(gateway_name, latest_cursor)

        final_cursor = strategy.get_trade_cursor(gateway_name)
        self.logger.info(
            f"[Engine] recovery completed strategy={strategy.strategy_name} "
            f"gateway={gateway_name} trades=0 pending_orders=0 "
            f"cursor={final_cursor}"
        )

    def _handle_trade_recovery(self, gateway_name: str) -> None:
        if not self.all_synced:
            self.logger.debug(
                f"[Engine] ignore reconnect recovery before startup sync "
                f"gateway={gateway_name}"
            )
            return
        for strategy in self.strategy_manager.strategies.values():
            if gateway_name in strategy.gateways():
                self._recover_strategy_gateway(strategy, gateway_name)

    def stop(self) -> None:
        """停止引擎"""
        self.logger.info("正在停止交易引擎...")
        self.active = False
        self.strategy_manager.stop_all()
        for gateway_name, gateway in self.gateways.items():
            close = getattr(gateway, "close", None)
            if not callable(close):
                continue
            try:
                close()
            except Exception:
                self.logger.exception(
                    f"[Engine] 关闭 Gateway 失败: {gateway_name}"
                )
        if self.main_thread:
            self.main_thread.join()
        self.logger.info("引擎已停止")

    def _run_event_loop(self) -> None:
        """核心事件循环"""
        while self.active:
            try:
                # 获取事件 (类型, 数据)
                event = self.event_queue.get(timeout=1.0)
                event_type, data = event
                
                if event_type == EngineEventType.TICK:
                    if self.all_synced:
                        self.strategy_manager.on_tick(data)
                elif event_type == EngineEventType.ACCOUNT_SYNC_DONE:
                    self._handle_account_sync_done(data)
                elif event_type == EngineEventType.POSITION_SYNC_DONE:
                    self._handle_position_sync_done(data)
                elif event_type == EngineEventType.POSITION_QUERY_SYNC_DONE:
                    self._handle_position_query_sync_done(data)
                elif event_type == EngineEventType.ORDER:
                    self.strategy_manager.on_order(data)
                elif event_type == EngineEventType.TRADE:
                    self.strategy_manager.on_trade(data)
                elif event_type == EngineEventType.TRADE_RECOVERY:
                    gateway_name = str(data)
                    try:
                        self._handle_trade_recovery(gateway_name)
                    except Exception as exc:
                        self.fail_gateway(
                            gateway_name,
                            f"trade/order recovery failed: {exc}",
                        )
                        raise
                elif event_type == EngineEventType.ACCOUNT:
                    self.strategy_manager.on_account(data)
                elif event_type == EngineEventType.POSITION:
                    self.strategy_manager.on_position(data)
                    
            except Empty:
                continue
            except Exception as e:
                self.logger.exception(f"事件处理发生异常: {e}")

    # --- 数据推送接口 (由 SPI/Gateway 调用) ---
    def note_trading_day(self, trading_day: str) -> None:
        """CTP reported trading day overrides the clock and rolls CTP books."""
        try:
            day = normalize_trading_day(trading_day)
        except TradingDayError:
            self.logger.error(f"ignoring invalid CTP trading day: {trading_day!r}")
            return
        self.exchange_trading_day = day
        self.trading_day = day
        for strategy in self.strategy_manager.strategies.values():
            roll = getattr(strategy, "roll_to_trading_day", None)
            if callable(roll):
                roll(day)

    def put_tick(self, tick: TickData) -> None:
        self.event_queue.put((EngineEventType.TICK, tick))

    def put_account_sync_done(self, gateway_name: str) -> None:
        self.event_queue.put((EngineEventType.ACCOUNT_SYNC_DONE, gateway_name))

    def put_position_sync_done(self, gateway_name: str) -> None:
        self.event_queue.put((EngineEventType.POSITION_SYNC_DONE, gateway_name))

    def put_position_query_sync_done(
        self,
        gateway_name: str,
        query_id: str = "",
    ) -> None:
        self.event_queue.put(
            (
                EngineEventType.POSITION_QUERY_SYNC_DONE,
                (gateway_name, query_id),
            )
        )

    def put_sync_done(self, gateway_name: str) -> None:
        """兼容旧接口，映射到持仓同步完成"""
        self.put_position_sync_done(gateway_name)

    def _handle_account_sync_done(self, gateway_name: str) -> None:
        if gateway_name in self.synced_accounts:
            return
            
        self.synced_accounts.add(gateway_name)
        self.logger.info(f"[Engine] 接口 {gateway_name} 资金同步完成")
        
        # 检查是否所有活跃接口的资金都已同步
        all_active_gateways = self._account_sync_gateway_names()
        pending_gateways = all_active_gateways - self.synced_accounts
        
        if not pending_gateways:
            self.accounts_synced = True
            self.positions_synced = True
            self.all_synced = True
            self.logger.info("[Engine] 所有活跃接口资金同步完成，跳过初始持仓查询")
            self._handle_all_synced()
        else:
            self.logger.info(f"[Engine] 尚有接口未完成资金同步: {pending_gateways}")

    def _handle_position_sync_done(self, gateway_name: str) -> None:
        if self.all_synced:
            return

        if gateway_name in self.synced_positions:
            return
            
        self.synced_positions.add(gateway_name)
        self.logger.info(f"[Engine] 接口 {gateway_name} 持仓同步完成")
        
        # 检查是否所有活跃接口的持仓都已同步
        all_active_gateways = self._account_sync_gateway_names()
        pending_gateways = all_active_gateways - self.synced_positions
        
        if not pending_gateways:
            self.positions_synced = True
            self.all_synced = True
            self._handle_all_synced()
        else:
            self.logger.info(f"[Engine] 尚有接口未完成持仓同步: {pending_gateways}")

    def _handle_position_query_sync_done(
        self,
        event_data: tuple[str, str],
    ) -> None:
        gateway_name, query_id = event_data
        self.strategy_manager.on_position_sync_done(gateway_name, query_id)

    def _handle_sync_done(self, gateway_name: str) -> None:
        """旧的统一同步处理逻辑，现在改为只处理持仓同步"""
        self._handle_position_sync_done(gateway_name)

    def put_order(self, order: OrderData) -> None:
        self.event_queue.put((EngineEventType.ORDER, order))

    def put_trade(self, trade: TradeData) -> None:
        trade_key = f"{trade.gateway_name}|{trade.order_id}|{trade.trade_id}"
        self.trade_event_counts[trade_key] = self.trade_event_counts.get(trade_key, 0) + 1
        self.logger.info(
            f"[Engine] enqueue TRADE key={trade_key} "
            f"count={self.trade_event_counts[trade_key]} "
            f"event_id={trade.event_id} strategy_id={trade.strategy_id} "
            f"symbol={trade.symbol} direction={trade.direction} "
            f"offset={trade.offset} volume={trade.volume} "
            f"trade_cursor={trade.trade_cursor} "
            f"queue_size_before={self.event_queue.qsize()}"
        )
        self.event_queue.put((EngineEventType.TRADE, trade))

    def put_trade_recovery(self, gateway_name: str) -> None:
        self.event_queue.put((EngineEventType.TRADE_RECOVERY, gateway_name))

    def put_account(self, account: AccountData) -> None:
        self.event_queue.put((EngineEventType.ACCOUNT, account))

    def put_position(self, position: PositionData) -> None:
        self.event_queue.put((EngineEventType.POSITION, position))

    # --- 策略执行指令 (由 Strategy 调用) ---
    def send_order(self, 
                   symbol: str, 
                   price: float, 
                   volume: int, 
                   direction: Direction, 
                   offset: Offset = Offset.NONE,
                   gateway_name: str = GatewayName.CTP.value,
                   strategy_id: str = "") -> str:
        """发单指令映射到具体的 Gateway"""
        self.logger.debug(
            f"[Engine] send_order request strategy_id={strategy_id or '<empty>'} "
            f"symbol={symbol} price={price} volume={volume} "
            f"volume_type={type(volume).__name__} direction={direction} "
            f"offset={offset} gateway={gateway_name}"
        )
        if self.halted:
            self.logger.error(
                "[Engine] send_order refused: trader session halt is latched "
                f"symbol={symbol} gateway_name={gateway_name} "
                f"reason={self.fatal_error}"
            )
            return ""
        if not isinstance(volume, int):
            self.logger.error(f"[Engine] send_order 错误: volume 无法转换为 int: {volume}")
            return ""

        if not self._is_valid_tick_price(symbol, price):
            self.logger.error(
                f"[Engine] send_order 错误: price 不是 tick_size 的整数倍: "
                f"symbol={symbol}, price={price}, "
                f"tick_size={self.symbol_tick_size_map.get(symbol)}, "
                f"volume={volume}, direction={direction}, offset={offset}, "
                f"gateway_name={gateway_name}"
            )
            return ""

        gateway_symbol = symbol
        if strategy_id:
            strategy = self.strategy_manager.strategies.get(strategy_id)
            if strategy is not None:
                configured_gateway = strategy.get_gateway(symbol)
                if configured_gateway != gateway_name:
                    self.logger.error(
                        f"[Engine] send_order route mismatch: strategy={strategy_id} "
                        f"symbol={symbol} configured_td_gateway={configured_gateway or '<missing>'} "
                        f"requested_gateway={gateway_name}"
                    )
                    return ""
                gateway_symbol = strategy.get_td_symbol(symbol) or ""
                if not gateway_symbol:
                    self.logger.error(
                        f"[Engine] send_order route missing native symbol: "
                        f"strategy={strategy_id} symbol={symbol} td_gateway={gateway_name}"
                    )
                    return ""

        gateway = self.gateways.get(gateway_name)
        if gateway:
            is_connected = getattr(gateway, "is_connected", None)
            if callable(is_connected) and not is_connected():
                self.logger.error(
                    f"[Engine] send_order 错误: gateway 未连接，拒绝发单: "
                    f"symbol={symbol}, gateway_name={gateway_name}"
                )
                return ""
            if gateway_name == GatewayName.TAP.value:
                client_order_id = gateway.send_order(
                    gateway_symbol,
                    price,
                    volume,
                    direction,
                    strategy_id=strategy_id,
                )
            else:
                client_order_id = gateway.send_order(
                    gateway_symbol,
                    price,
                    volume,
                    direction,
                    offset,
                    strategy_id=strategy_id,
                )
            if client_order_id:
                self.logger.info(
                    f"[Engine] send_order accepted strategy_id={strategy_id} "
                    f"gateway={gateway_name} symbol={symbol} gateway_symbol={gateway_symbol} "
                    f"client_order_id={client_order_id}"
                )
            else:
                self.logger.warning(
                    f"[Engine] send_order returned no order id "
                    f"strategy_id={strategy_id or '<empty>'} "
                    f"gateway={gateway_name} symbol={symbol}"
                )
            return client_order_id
        self.logger.error(f"[Engine] 错误: 未找到可用的 Gateway {gateway_name}")
        return ""

    def cancel_order(
        self,
        order: OrderData,
        gateway_name: str = GatewayName.CTP.value,
        strategy_id: str = "",
    ) -> None:
        """撤单指令"""
        if self.halted:
            self.logger.error(
                "[Engine] cancel_order refused: trader session halt is latched "
                f"gateway={gateway_name} order_id={order.order_id} "
                f"reason={self.fatal_error}"
            )
            return
        gateway = self.gateways.get(gateway_name)
        if gateway:
            self.logger.debug(
                f"[Engine] cancel_order dispatch strategy_id={strategy_id or '<empty>'} "
                f"gateway={gateway_name} order_id={order.order_id} "
                f"client_order_id={order.client_order_id} "
                f"broker_order_id={order.broker_order_id}"
            )
            gateway.cancel_order(order, strategy_id=strategy_id)
        else:
            self.logger.error(
                f"[Engine] cancel_order failed: gateway not found "
                f"gateway={gateway_name} order_id={order.order_id}"
            )

    def query_account(
        self,
        gateway_name: str = GatewayName.CTP.value,
        *,
        force_refresh: bool = True,
        max_age_ms: Optional[int] = None,
    ) -> None:
        gateway = self.gateways.get(gateway_name)
        if not gateway:
            self.logger.error(f"[Engine] 未找到资金查询接口 {gateway_name}")
            return
        gateway.query_account(**_snapshot_query_kwargs(force_refresh, max_age_ms))

    def query_fund(
        self,
        gateway_name: str = GatewayName.TAP.value,
        *,
        force_refresh: bool = True,
        max_age_ms: Optional[int] = None,
    ):
        gateway = self.gateways.get(gateway_name)
        if not gateway:
            self.logger.error(f"[Engine] 未找到资金查询接口 {gateway_name}")
            return None
        query_fund = getattr(gateway, "query_fund", None)
        if query_fund is None:
            self.logger.error(f"[Engine] {gateway_name} 不支持 qry_fund")
            return None
        return query_fund(**_snapshot_query_kwargs(force_refresh, max_age_ms))

    def query_position(
        self,
        symbol: str = "",
        gateway_name: str = GatewayName.CTP.value,
        query_id: str = "",
        *,
        force_refresh: bool = True,
        max_age_ms: Optional[int] = None,
    ) -> None:
        gateway = self.gateways.get(gateway_name)
        if not gateway:
            self.logger.error(f"[Engine] 未找到持仓查询接口 {gateway_name}")
            return
        kwargs = _snapshot_query_kwargs(force_refresh, max_age_ms)
        if query_id:
            gateway.query_position(symbol, query_id=query_id, **kwargs)
        else:
            gateway.query_position(symbol, **kwargs)

    def query_order(
        self,
        symbol: str = "",
        status: Union[str, OrderQueryStatus] = OrderQueryStatus.PENDING,
        order_sys_id: str = "",
        gateway_name: str = GatewayName.CTP.value,
    ) -> None:
        gateway = self.gateways.get(gateway_name) or list(self.gateways.values())[0]
        if gateway:
            gateway.query_order(symbol, status, order_sys_id)
