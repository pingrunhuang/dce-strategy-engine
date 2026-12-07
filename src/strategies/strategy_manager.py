import os
import json
import pkgutil
import importlib
import inspect
from dataclasses import asdict, is_dataclass
from datetime import datetime, timezone
from typing import Dict, List, Any, Type
from src.strategies import base_strategy as base_strategy_module
from src.strategies.base_strategy import BaseStrategy
from src.models import TickData, OrderData, TradeData, AccountData, PositionData
from src.logger import ENGINE_LOGGER
from src.instrument_routes import InstrumentRouteConfigError

class StrategyManager:
    def __init__(
        self,
        engine: Any,
        strategies_dir: str,
        unroutable_events_path: str = "output/unroutable_strategy_events.jsonl",
    ):
        self.engine: Any = engine
        self.strategies_dir: str = strategies_dir
        self.strategies: Dict[str, BaseStrategy] = {}
        self.trade_dispatch_counts: Dict[str, int] = {}
        self.unroutable_order_count: int = 0
        self.unroutable_trade_count: int = 0
        self.unroutable_events_path = unroutable_events_path

    def load_strategies(self, config_ini: Any = None) -> None:
        """动态加载指定目录下的所有策略"""
        ENGINE_LOGGER.info(
            "[StrategyManager] loaded base_strategy module path: "
            f"{getattr(base_strategy_module, '__file__', '<unknown>')}"
        )
        if not os.path.exists(self.strategies_dir):
            os.makedirs(self.strategies_dir)
            return

        # 获取目录名用于 import
        package_name = self.strategies_dir.replace("/", ".").strip(".")

        for loader, module_name, is_pkg in pkgutil.walk_packages([self.strategies_dir]):
            full_module_name = f"{package_name}.{module_name}"
            try:
                module = importlib.import_module(full_module_name)
                importlib.reload(module)

                for name, obj in inspect.getmembers(module):
                    if (inspect.isclass(obj) and 
                        issubclass(obj, BaseStrategy) and 
                        obj is not BaseStrategy):

                        # 检查 config.ini 中是否有该策略的配置，如果没有则跳过
                        if not config_ini or not config_ini.has_section(name):
                            continue

                        # 从 config.ini 中读取该策略的配置
                        settings: Dict[str, Any] = dict(config_ini.items(name))

                        strategy_instance: BaseStrategy = obj(self.engine, name, settings)
                        self.strategies[name] = strategy_instance
                        register_tick_size = getattr(
                            self.engine,
                            "register_symbol_tick_size",
                            None,
                        )
                        if callable(register_tick_size):
                            for symbol, tick_size in strategy_instance.symbol_tick_size_map.items():
                                register_tick_size(symbol, tick_size)
                        ENGINE_LOGGER.info(f"[StrategyManager] 成功加载策略: {name} (配置项: {len(settings)})")
            except InstrumentRouteConfigError:
                # Configuration errors are fatal: running without the affected
                # strategy could leave market-data and trading routes inconsistent.
                raise
            except Exception as e:
                ENGINE_LOGGER.error(f"[StrategyManager] 加载策略模块 {module_name} 失败: {e}")


    def start_all(self) -> None:
        for s in self.strategies.values():
            s.on_start()

    def stop_all(self) -> None:
        for s in self.strategies.values():
            try:
                s.on_stop()
            finally:
                s.save_positions()

    @staticmethod
    def _matches_symbol_gateway(strategy: BaseStrategy, event: Any) -> bool:
        event_gateway = str(getattr(event, "gateway_name", "")).upper()
        expected_gateway = strategy.get_gateway(event.symbol)
        return bool(event_gateway and expected_gateway == event_gateway)

    @staticmethod
    def _matches_gateway(strategy: BaseStrategy, event: Any) -> bool:
        event_gateway = str(getattr(event, "gateway_name", "")).upper()
        return bool(event_gateway and event_gateway in strategy.gateways())

    def on_tick(self, tick: TickData) -> None:
        for s in self.strategies.values():
            if not s.active:
                continue
            canonical_symbol = s.resolve_md_symbol(tick.gateway_name, tick.symbol)
            if canonical_symbol is None:
                continue
            if canonical_symbol == tick.symbol:
                s.on_tick(tick)
                continue
            routed_tick = TickData(**{
                **tick.__dict__,
                "symbol": canonical_symbol,
                "gateway_symbol": tick.gateway_symbol or tick.symbol,
            })
            s.on_tick(routed_tick)

    def on_order(self, order: OrderData) -> None:
        strategy = self._resolve_owned_strategy(order, "ORDER")
        if strategy is None:
            self.unroutable_order_count += 1
            return
        ENGINE_LOGGER.debug(
            f"[StrategyManager] route ORDER strategy_id={strategy.strategy_name} "
            f"gateway={order.gateway_name} symbol={order.symbol} "
            f"order_id={order.order_id} client_order_id={order.client_order_id} "
            f"broker_order_id={order.broker_order_id}"
        )
        strategy.on_order(order)

    def recover_order(self, order: OrderData) -> bool:
        strategy = self._resolve_owned_strategy(
            order,
            "RECOVERED_ORDER",
            require_active=False,
        )
        if strategy is None:
            self.unroutable_order_count += 1
            return False
        strategy.on_order(order)
        ENGINE_LOGGER.info(
            f"[StrategyManager] recovered pending order "
            f"strategy_id={strategy.strategy_name} gateway={order.gateway_name} "
            f"symbol={order.symbol} order_id={order.order_id} "
            f"status={order.status.value.value} traded={order.traded}/{order.volume}"
        )
        return True

    def recover_trade(self, trade: TradeData) -> bool:
        """Normalize and apply one persisted TD trade before strategy activation."""
        strategy = self._resolve_owned_strategy(
            trade,
            "RECOVERED_TRADE",
            require_active=False,
        )
        if strategy is None:
            self.unroutable_trade_count += 1
            return False
        return strategy.process_trade(trade)

    def on_trade(self, trade: TradeData) -> None:
        trade_key = f"{trade.gateway_name}|{trade.order_id}|{trade.trade_id}"
        self.trade_dispatch_counts[trade_key] = self.trade_dispatch_counts.get(trade_key, 0) + 1
        strategy = self._resolve_owned_strategy(trade, "TRADE")
        active_strategy_names = [strategy.strategy_name] if strategy else []
        ENGINE_LOGGER.info(
            f"[StrategyManager] dispatch TRADE key={trade_key} "
            f"count={self.trade_dispatch_counts[trade_key]} "
            f"active_strategies={active_strategy_names} "
            f"event_id={trade.event_id} strategy_id={trade.strategy_id} "
            f"symbol={trade.symbol} direction={trade.direction} "
            f"offset={trade.offset} volume={trade.volume}"
        )
        if strategy is None:
            self.unroutable_trade_count += 1
            return
        gateways = getattr(self.engine, "gateways", None)
        gateway = gateways.get(trade.gateway_name) if isinstance(gateways, dict) else None
        if (
            callable(getattr(gateway, "get_latest_trade_cursor", None))
            and trade.trade_cursor <= 0
        ):
            ENGINE_LOGGER.error(
                f"[StrategyManager] reject live trade without durable cursor "
                f"gateway={trade.gateway_name} strategy_id={trade.strategy_id} "
                f"event_id={trade.event_id}"
            )
            fail_gateway = getattr(self.engine, "fail_gateway", None)
            if callable(fail_gateway):
                fail_gateway(
                    trade.gateway_name,
                    f"live trade missing durable cursor event_id={trade.event_id}",
                )
            return
        strategy.process_trade(trade)

    def _resolve_owned_strategy(
        self,
        event: Any,
        event_type: str,
        *,
        require_active: bool = True,
    ) -> BaseStrategy | None:
        strategy_id = str(getattr(event, "strategy_id", "") or "").strip()
        if not strategy_id:
            reason = "missing_strategy_id"
            ENGINE_LOGGER.error(
                f"[StrategyManager] unroutable {event_type}: missing strategy_id "
                f"symbol={getattr(event, 'symbol', '')} "
                f"gateway={getattr(event, 'gateway_name', '')}"
            )
            self._record_unroutable_event(event, event_type, reason)
            return None

        strategy = self.strategies.get(strategy_id)
        if strategy is None:
            reason = "unknown_strategy_id"
            ENGINE_LOGGER.warning(
                f"[StrategyManager] unroutable {event_type}: unknown "
                f"strategy_id={strategy_id} symbol={getattr(event, 'symbol', '')} "
                f"gateway={getattr(event, 'gateway_name', '')}"
            )
            self._record_unroutable_event(event, event_type, reason)
            return None
        if require_active and not strategy.active:
            reason = "inactive_strategy"
            ENGINE_LOGGER.error(
                f"[StrategyManager] unroutable {event_type}: inactive "
                f"strategy_id={strategy_id}"
            )
            self._record_unroutable_event(event, event_type, reason)
            return None
        event_gateway = str(getattr(event, "gateway_name", "")).upper()
        native_symbol = str(getattr(event, "gateway_symbol", "") or event.symbol)
        canonical_symbol = strategy.resolve_td_symbol(event_gateway, native_symbol)
        if canonical_symbol is None:
            # Accept an event that was already normalized earlier in the pipeline.
            if strategy.get_gateway(event.symbol) == event_gateway:
                canonical_symbol = event.symbol
            else:
                reason = "symbol_gateway_mismatch"
                ENGINE_LOGGER.error(
                    f"[StrategyManager] unroutable {event_type}: no TD symbol route "
                    f"strategy_id={strategy_id} symbol={event.symbol} "
                    f"gateway={event_gateway} gateway_symbol={native_symbol}"
                )
                self._record_unroutable_event(event, event_type, reason)
                return None
        if hasattr(event, "gateway_symbol"):
            event.gateway_symbol = native_symbol
        event.symbol = canonical_symbol
        if not self._matches_symbol_gateway(strategy, event):
            reason = "symbol_gateway_mismatch"
            ENGINE_LOGGER.error(
                f"[StrategyManager] unroutable {event_type}: ownership does not "
                f"match configured symbol/gateway strategy_id={strategy_id} "
                f"symbol={getattr(event, 'symbol', '')} "
                f"gateway={getattr(event, 'gateway_name', '')}"
            )
            self._record_unroutable_event(event, event_type, reason)
            return None
        return strategy

    def _record_unroutable_event(
        self,
        event: Any,
        event_type: str,
        reason: str,
    ) -> None:
        try:
            payload = asdict(event) if is_dataclass(event) else vars(event)
            record = {
                "recorded_at": datetime.now(timezone.utc).isoformat(
                    timespec="microseconds"
                ),
                "event_type": event_type,
                "reason": reason,
                "payload": payload,
            }
            output_dir = os.path.dirname(self.unroutable_events_path)
            if output_dir:
                os.makedirs(output_dir, exist_ok=True)
            with open(self.unroutable_events_path, "a", encoding="utf-8") as file:
                file.write(
                    json.dumps(
                        record,
                        ensure_ascii=False,
                        separators=(",", ":"),
                        default=lambda value: getattr(value, "value", str(value)),
                    )
                )
                file.write("\n")
                file.flush()
                os.fsync(file.fileno())
            ENGINE_LOGGER.debug(
                f"[StrategyManager] persisted unroutable {event_type} "
                f"reason={reason} path={self.unroutable_events_path}"
            )
        except Exception:
            ENGINE_LOGGER.exception(
                f"[StrategyManager] failed to persist unroutable {event_type}"
            )

    def on_account(self, account: AccountData) -> None:
        for s in self.strategies.values():
            if self._matches_gateway(s, account):
                s.on_account(account)

    def on_position(self, position: PositionData) -> None:
        for s in self.strategies.values():
            if getattr(s, "receive_all_positions", False):
                s.on_position(position)
                continue
            canonical_symbol = s.resolve_td_symbol(
                position.gateway_name,
                position.gateway_symbol or position.symbol,
            )
            if canonical_symbol is None:
                continue
            if canonical_symbol == position.symbol:
                s.on_position(position)
                continue
            routed_position = PositionData(**{
                **position.__dict__,
                "symbol": canonical_symbol,
                "gateway_symbol": position.gateway_symbol or position.symbol,
            })
            s.on_position(routed_position)

    def on_position_sync_done(
        self,
        gateway_name: str,
        query_id: str = "",
    ) -> None:
        for s in self.strategies.values():
            if s.active and gateway_name in s.gateways():
                s.on_position_sync_done(gateway_name, query_id)
