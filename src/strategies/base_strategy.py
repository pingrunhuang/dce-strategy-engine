import os
import json
import copy
import hashlib
import tempfile
from abc import ABC, abstractmethod
from datetime import datetime
from typing import TYPE_CHECKING, Any, List, Dict, Optional, Union, Tuple
import pandas as pd

if TYPE_CHECKING:
    from src.engine import TradingEngine
from src.models import (
    TickData,
    OrderData,
    TradeData,
    Direction,
    Offset,
    AccountData,
    PositionData,
    Status,
    GatewayName,
    OrderQueryStatus,
)
from src.errors import (
    MissingTradeEventIdError,
    PositionFileMissingError,
    TradeEventConflictError,
)
from src.trading_day import TradingDayError, current_trading_day, normalize_trading_day
from src.logger import setup_logger
from src.strategy_state import StrategyStateStore
from src.instrument_routes import (
    InstrumentRoute,
    InstrumentRouteConfigError,
    parse_instrument_routes,
)

class StrategyContext(dict):
    
    """递归支持属性访问的字典"""
    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        # 递归转换子字典
        for k, v in self.items():
            if isinstance(v, dict) and not isinstance(v, StrategyContext):
                self[k] = StrategyContext(v)

    """允许通过属性访问的字典，支持 self.context.key = value"""
    def __getattr__(self, key):
        try:
            return self[key]
        except KeyError:
            raise AttributeError(f"'StrategyContext' object has no attribute '{key}'")

    def __setattr__(self, key, value):
        self[key] = value

    def __delattr__(self, key):
        try:
            del self[key]
        except KeyError:
            raise AttributeError(f"'StrategyContext' object has no attribute '{key}'")

class BaseStrategy(ABC):
    def __init__(self, engine: "TradingEngine", name: str = "BaseStrategy", settings: Dict[str, Any] = None):
        self.engine: "TradingEngine" = engine
        self.strategy_name: str = name
        self.settings: Dict[str, Any] = settings or {}
        self.active: bool = False
        self.is_on_position: bool = False
        
        # 1. In-memory strategy state
        self.context: StrategyContext = StrategyContext()

        # 2. 持仓缓存字典
        self.long_positions: Dict[str, PositionData] = {}
        self.short_positions: Dict[str, PositionData] = {}
        
        # 3. 活跃报单字典 (order_id -> OrderData)
        self.active_orders: Dict[str, OrderData] = {}
        self.trade_apply_counts: Dict[str, int] = {}
        self.processed_trade_event_ids: set[str] = set()
        self.trade_event_payload_hashes: Dict[str, str] = {}
        self.duplicate_trade_event_counts: Dict[str, int] = {}
        self._positions_loaded: bool = False
        self._positions_saved: bool = False
        self._book_trading_day: str = ""
        self._state_store: Optional[StrategyStateStore] = None
        
        # Initialize strategy-specific logger
        self.logger = setup_logger(name)

        # 4. Parse canonical symbols and their market-data/trading routes.
        self.instrument_routes: Dict[str, InstrumentRoute] = {}
        self.symbol_gateway_map: Dict[str, str] = {}
        self.symbol_md_gateway_map: Dict[str, str] = {}
        self.symbol_tick_size_map: Dict[str, float] = {}
        self._md_native_to_symbol: Dict[Tuple[str, str], str] = {}
        self._td_native_to_symbol: Dict[Tuple[str, str], str] = {}
        self._flat_symbols: List[str] = []
        self._parse_symbols()

    def _parse_symbols(self) -> None:
        """解析 settings 中的 symbols 配置"""
        symbols_str = self.settings.get("symbols", "").strip()
        if not symbols_str:
            return

        try:
            self.instrument_routes = parse_instrument_routes(
                symbols_str,
                self.strategy_name,
            )
        except InstrumentRouteConfigError as exc:
            self.logger.error(str(exc))
            raise

        for symbol, route in self.instrument_routes.items():
            self.symbol_gateway_map[symbol] = route.td.gateway
            self.symbol_md_gateway_map[symbol] = route.md.gateway
            self._md_native_to_symbol[(route.md.gateway, route.md.symbol)] = symbol
            self._td_native_to_symbol[(route.td.gateway, route.td.symbol)] = symbol
            if route.tick_size is not None:
                self.symbol_tick_size_map[symbol] = route.tick_size
            self._flat_symbols.append(symbol)


    def on_init(self) -> None:
        """策略初始化"""
        self.load_positions()

    def on_start(self) -> None:
        """启动策略"""
        self.context.trading_date = self.get_today_date()
        self.trade_apply_counts.clear()
        self.processed_trade_event_ids.clear()
        self.trade_event_payload_hashes.clear()
        self.duplicate_trade_event_counts.clear()
        self.active = True
        self.logger.debug(
            f"[BaseStrategy] 已初始化当前session成交缓存 "
            f"strategy={self.strategy_name}"
        )

    def get_today_date(self) -> int:
        """Return the local calendar date as YYYYMMDD."""
        return int(datetime.now().strftime("%Y%m%d"))

    def on_stop(self) -> None:
        """停止策略"""
        self.save_positions()
        self.active = False

    def _positions_output_dir(self) -> str:
        return os.path.join("output", self.strategy_name)

    def positions_file_path(self) -> str:
        return os.path.join(self._positions_output_dir(), "positions.json")

    def engine_state_file_path(self) -> str:
        return os.path.join(self._positions_output_dir(), "engine_state.sqlite3")

    def _get_state_store(self) -> StrategyStateStore:
        path = self.engine_state_file_path()
        if self._state_store is None or self._state_store.path != path:
            os.makedirs(self._positions_output_dir(), exist_ok=True)
            self._state_store = StrategyStateStore(path, self.strategy_name)
            self._state_store.initialize_schema()
        return self._state_store

    def _uses_today_yesterday_positions(self, symbol: str) -> bool:
        return self.get_gateway(symbol) in {
            GatewayName.CTP.value,
            GatewayName.RH_CN.value,
        }

    def _uses_dual_side_positions(self, symbol: str) -> bool:
        """Return whether long and short positions are tracked independently."""
        return self.get_gateway(symbol) in {
            GatewayName.CTP.value,
            GatewayName.RH_CN.value,
        }

    def _zero_position_entry(self) -> Dict[str, Dict[str, int]]:
        return {
            "long": {"volume": 0, "yesterday_volume": 0},
            "short": {"volume": 0, "yesterday_volume": 0},
        }

    def _position_template(self) -> Dict[str, Dict[str, Dict[str, int]]]:
        return {symbol: self._zero_position_entry() for symbol in self.symbols()}

    def _ordered_position_symbols(self) -> List[str]:
        symbols = list(self.symbols())
        extras = set(self.long_positions) | set(self.short_positions)
        for symbol in sorted(extras):
            if symbol not in symbols:
                symbols.append(symbol)
        return symbols

    def _write_positions_file(self, data: Dict[str, Any]) -> None:
        output_dir = self._positions_output_dir()
        os.makedirs(output_dir, exist_ok=True)
        fd, temp_path = tempfile.mkstemp(
            prefix="positions.", suffix=".tmp", dir=output_dir, text=True
        )
        try:
            with os.fdopen(fd, "w", encoding="utf-8") as f:
                json.dump(data, f, indent=4, ensure_ascii=False)
                f.write("\n")
                f.flush()
                os.fsync(f.fileno())
            os.replace(temp_path, self.positions_file_path())
        except Exception:
            try:
                os.unlink(temp_path)
            except FileNotFoundError:
                pass
            raise

    def _entry_int(self, entry: Dict[str, Any], side: str, field: str) -> int:
        side_entry = entry.get(side, {})
        value = side_entry.get(field, 0)
        try:
            return int(value)
        except (TypeError, ValueError):
            raise ValueError(
                f"positions.json invalid value for {side}.{field}: {value!r}"
            )

    def _should_roll_today_to_yesterday_on_save(self) -> bool:
        now = datetime.now()
        return 15 <= now.hour < 18

    def _is_domestic_dce_gateway(self, gateway_name: str) -> bool:
        """CTP and RH_CN are both domestic DCE trading paths."""
        return str(gateway_name or "").strip().upper() in {
            GatewayName.CTP.value,
            GatewayName.RH_CN.value,
        }

    def _symbol_td_is_domestic_dce(self, symbol: str) -> bool:
        return self._is_domestic_dce_gateway(self.get_gateway(symbol))

    def _trade_is_domestic_dce(self, trade: TradeData) -> bool:
        gateway_name = str(trade.gateway_name or "").strip().upper()
        if not gateway_name:
            gateway_name = str(self.get_gateway(trade.symbol) or "").strip().upper()
        return self._is_domestic_dce_gateway(gateway_name)

    def _current_trading_day(self) -> str:
        engine_day = getattr(self.engine, "exchange_trading_day", None)
        if isinstance(engine_day, str) and engine_day.strip():
            return normalize_trading_day(engine_day)
        return current_trading_day(override=os.getenv("DCE_TRADING_DAY"))

    def _roll_domestic_today_into_yesterday(self) -> None:
        for positions in (self.long_positions, self.short_positions):
            for symbol, position in positions.items():
                if self._symbol_td_is_domestic_dce(symbol):
                    position.yesterday_volume = int(position.volume)

    def _apply_domestic_trading_day(self, trading_day: str) -> bool:
        """Roll domestic (CTP/RH_CN) today lots into yesterday when the trading day moves forward.

        A missing stored trading day is treated like the DCE engine: the book
        rolls once, then records the current day so a restart does not roll again.
        """
        new_day = normalize_trading_day(trading_day)
        stored = self._book_trading_day
        if stored == new_day:
            return False
        if stored and new_day < stored:
            self.logger.error(
                f"[BaseStrategy] refusing to move trading day backwards "
                f"strategy={self.strategy_name} from={stored} to={new_day}"
            )
            return False
        self._roll_domestic_today_into_yesterday()
        self._book_trading_day = new_day
        self._positions_saved = False
        self.logger.info(
            f"[BaseStrategy] rolled domestic today positions into yesterday "
            f"strategy={self.strategy_name} trading_day={new_day} "
            f"previous_trading_day={stored or '<missing>'}"
        )
        return True

    def roll_to_trading_day(self, trading_day: str) -> None:
        if self._apply_domestic_trading_day(trading_day):
            self.save_positions()

    def _net_position_values(self, symbol: str) -> Tuple[int, int, str]:
        """Return signed net volume, signed yesterday volume and gateway."""
        long_pos = self.long_positions.get(symbol)
        short_pos = self.short_positions.get(symbol)
        net_volume = (long_pos.volume if long_pos else 0) - (
            short_pos.volume if short_pos else 0
        )
        net_yesterday = (long_pos.yesterday_volume if long_pos else 0) - (
            short_pos.yesterday_volume if short_pos else 0
        )
        gateway_name = (
            (long_pos.gateway_name if long_pos else "")
            or (short_pos.gateway_name if short_pos else "")
            or self.get_gateway(symbol)
            or ""
        )
        return int(net_volume), int(net_yesterday), gateway_name

    def _set_net_position(
        self,
        symbol: str,
        net_volume: int,
        net_yesterday: int = 0,
        gateway_name: str = "",
    ) -> None:
        """Store one symbol in canonical net form (at most one direction)."""
        self.long_positions.pop(symbol, None)
        self.short_positions.pop(symbol, None)
        if net_volume == 0:
            return

        direction = Direction.BUY if net_volume > 0 else Direction.SELL
        volume = abs(int(net_volume))
        if self._uses_today_yesterday_positions(symbol):
            same_side_yesterday = net_yesterday if net_volume > 0 else -net_yesterday
            yesterday_volume = min(volume, max(0, int(same_side_yesterday)))
        else:
            yesterday_volume = 0

        position = PositionData(
            symbol=symbol,
            direction=direction,
            volume=volume,
            yesterday_volume=yesterday_volume,
            gateway_name=gateway_name or self.get_gateway(symbol) or "",
        )
        target = self.long_positions if net_volume > 0 else self.short_positions
        target[symbol] = position

    def _normalize_symbol_position(self, symbol: str) -> bool:
        """Collapse net-position venues to one side; preserve CTP/RH_CN hedges."""
        if self._uses_dual_side_positions(symbol):
            return False

        long_pos = self.long_positions.get(symbol)
        short_pos = self.short_positions.get(symbol)
        before = (
            long_pos.volume if long_pos else 0,
            long_pos.yesterday_volume if long_pos else 0,
            short_pos.volume if short_pos else 0,
            short_pos.yesterday_volume if short_pos else 0,
        )
        net_volume, net_yesterday, gateway_name = self._net_position_values(symbol)
        self._set_net_position(symbol, net_volume, net_yesterday, gateway_name)
        normalized_long = self.long_positions.get(symbol)
        normalized_short = self.short_positions.get(symbol)
        after = (
            normalized_long.volume if normalized_long else 0,
            normalized_long.yesterday_volume if normalized_long else 0,
            normalized_short.volume if normalized_short else 0,
            normalized_short.yesterday_volume if normalized_short else 0,
        )
        return before != after

    def _normalize_all_positions(self) -> list[str]:
        normalized_symbols: list[str] = []
        for symbol in set(self.long_positions) | set(self.short_positions):
            if self._normalize_symbol_position(symbol):
                normalized_symbols.append(symbol)
        return sorted(normalized_symbols)

    def _positions_export_data(self) -> Dict[str, Dict[str, Dict[str, int]]]:
        self._normalize_all_positions()
        data: Dict[str, Dict[str, Dict[str, int]]] = {}
        for symbol in self._ordered_position_symbols():
            long_pos = self.long_positions.get(symbol)
            short_pos = self.short_positions.get(symbol)
            tracks_position_date = self._uses_today_yesterday_positions(symbol)
            data[symbol] = {
                "long": {
                    "volume": long_pos.volume if long_pos else 0,
                    "yesterday_volume": (
                        long_pos.yesterday_volume
                        if long_pos and tracks_position_date
                        else 0
                    ),
                },
                "short": {
                    "volume": short_pos.volume if short_pos else 0,
                    "yesterday_volume": (
                        short_pos.yesterday_volume
                        if short_pos and tracks_position_date
                        else 0
                    ),
                },
            }
        return data

    def load_positions(self) -> None:
        """Load the operator-maintained positions.json as startup authority."""
        if self._positions_loaded:
            return

        file_path = self.positions_file_path()
        if not os.path.exists(file_path):
            template = self._position_template()
            template["trading_day"] = self._current_trading_day()
            self._write_positions_file(template)
            self.logger.error(
                f"[BaseStrategy] 缺少仓位文件 {file_path}，已生成全 0 模板；"
                "请人工确认后重新启动 engine"
            )
            raise PositionFileMissingError(file_path)

        try:
            with open(file_path, "r", encoding="utf-8") as f:
                raw_positions = json.load(f)
        except Exception as e:
            self.logger.error(f"[BaseStrategy] 加载仓位文件失败 ({file_path}): {e}")
            raise

        if not isinstance(raw_positions, dict):
            raise ValueError(f"positions.json must contain an object: {file_path}")

        self.long_positions.clear()
        self.short_positions.clear()

        stored_trading_day = ""
        for symbol, entry in raw_positions.items():
            if symbol == "trading_day":
                stored_trading_day = str(entry or "").strip()
                continue
            if not isinstance(entry, dict):
                raise ValueError(f"positions.json entry for {symbol} must be an object")

            long_volume = self._entry_int(entry, "long", "volume")
            short_volume = self._entry_int(entry, "short", "volume")
            if long_volume < 0 or short_volume < 0:
                raise ValueError(f"positions.json volumes must be >= 0 for {symbol}")

            if self._uses_today_yesterday_positions(symbol):
                long_yesterday = self._entry_int(entry, "long", "yesterday_volume")
                short_yesterday = self._entry_int(entry, "short", "yesterday_volume")
            else:
                long_yesterday = 0
                short_yesterday = 0

            if long_volume > 0:
                self.long_positions[symbol] = PositionData(
                    symbol=symbol,
                    direction=Direction.BUY,
                    volume=long_volume,
                    yesterday_volume=min(long_volume, max(0, long_yesterday)),
                    gateway_name=self.get_gateway(symbol) or "",
                )
            if short_volume > 0:
                self.short_positions[symbol] = PositionData(
                    symbol=symbol,
                    direction=Direction.SELL,
                    volume=short_volume,
                    yesterday_volume=min(short_volume, max(0, short_yesterday)),
                    gateway_name=self.get_gateway(symbol) or "",
                )

        normalized_symbols = self._normalize_all_positions()
        if normalized_symbols:
            self.logger.info(
                f"[BaseStrategy] 初始仓位已归并为净仓 symbols={normalized_symbols}"
            )
        self._get_state_store()
        self._positions_loaded = True
        if stored_trading_day:
            try:
                self._book_trading_day = normalize_trading_day(stored_trading_day)
            except TradingDayError as exc:
                raise ValueError(
                    f"positions.json trading_day is invalid: {stored_trading_day!r}"
                ) from exc
        else:
            self._book_trading_day = ""
        rolled = self._apply_domestic_trading_day(self._current_trading_day())
        if rolled:
            self.save_positions()
        self.logger.info(
            f"[BaseStrategy] 已从人工维护文件加载启动仓位 file={file_path} "
            f"trading_day={self._book_trading_day or '<missing>'}"
        )

    def save_positions(self) -> None:
        """Export dual-side or net positions according to each venue model."""
        rolled = self._apply_domestic_trading_day(self._current_trading_day())
        if self._positions_saved and not rolled:
            return

        roll_today_to_yesterday = self._should_roll_today_to_yesterday_on_save()
        if roll_today_to_yesterday:
            for symbol, position in self.long_positions.items():
                if (
                    self._uses_today_yesterday_positions(symbol)
                    and not self._symbol_td_is_domestic_dce(symbol)
                ):
                    position.yesterday_volume = int(position.volume)
            for symbol, position in self.short_positions.items():
                if (
                    self._uses_today_yesterday_positions(symbol)
                    and not self._symbol_td_is_domestic_dce(symbol)
                ):
                    position.yesterday_volume = int(position.volume)

        if not self._book_trading_day:
            self._book_trading_day = self._current_trading_day()
        data = self._positions_export_data()
        data["trading_day"] = self._book_trading_day

        try:
            self._write_positions_file(data)
            self._positions_saved = True
            self.logger.info(f"[BaseStrategy] 仓位已保存到 {self.positions_file_path()}")
        except Exception as e:
            self.logger.error(f"[BaseStrategy] 保存仓位失败 ({self.positions_file_path()}): {e}")
            raise

    @abstractmethod
    def on_tick(self, tick: TickData) -> None:
        """行情回调"""
        pass

    def on_order(self, order: OrderData) -> None:
        """报单更新回调 (基类维护 active_orders), 使用order_ref作为key是因为这是send_order发出去之后（还没到交易所），gateway能拿到的id，便于查询"""
        if order.status.value in [Status.TRADED, Status.CANCELLED, Status.REJECTED]:
            self.active_orders.pop(order.order_id, None)
        elif order.status.value in [Status.SUBMITTED, Status.PARTTRADED]:
            self.active_orders[order.order_id] = order 

    def _trade_key(self, trade: TradeData) -> str:
        return f"{trade.gateway_name}|{trade.order_id}|{trade.trade_id}"

    def _position_debug_snapshot(self, symbol: str) -> Dict[str, int]:
        long_pos = self.long_positions.get(symbol)
        short_pos = self.short_positions.get(symbol)
        long_volume = long_pos.volume if long_pos else 0
        short_volume = short_pos.volume if short_pos else 0
        long_yesterday = long_pos.yesterday_volume if long_pos else 0
        short_yesterday = short_pos.yesterday_volume if short_pos else 0
        return {
            "long": long_volume,
            "short": short_volume,
            "net": long_volume - short_volume,
            "long_yesterday": long_yesterday,
            "short_yesterday": short_yesterday,
        }

    def _trade_payload(self, trade: TradeData) -> Dict[str, Any]:
        return {
            "symbol": trade.symbol,
            "exchange": trade.exchange,
            "trade_id": trade.trade_id,
            "order_id": trade.order_id,
            "direction": trade.direction.value,
            "offset": trade.offset.value,
            "price": trade.price,
            "volume": trade.volume,
            "trade_time": trade.trade_time,
            "gateway_name": trade.gateway_name,
            "account_id": trade.account_id,
            "client_id": trade.client_id,
            "strategy_id": trade.strategy_id,
            "trading_day": trade.trading_day,
            "trade_cursor": trade.trade_cursor,
        }

    def get_trade_cursor(self, gateway_name: str) -> Optional[int]:
        return self._get_state_store().get_trade_cursor(gateway_name)

    def set_trade_cursor(self, gateway_name: str, cursor: int) -> None:
        self._get_state_store().set_trade_cursor(gateway_name, cursor)

    def process_trade(self, trade: TradeData) -> bool:
        """Apply one live or recovered trade exactly once.

        The event payload cache is session-only; the per-gateway proxy cursor is
        durable and is committed atomically with positions. Returns True when
        this call applied the event, or False for an already committed trade.
        """
        event_id = str(trade.event_id or "").strip()
        if not event_id:
            self.logger.error(
                f"[BaseStrategy] reject trade without event_id "
                f"strategy={self.strategy_name} order_id={trade.order_id} "
                f"trade_id={trade.trade_id} gateway={trade.gateway_name}"
            )
            raise MissingTradeEventIdError(
                f"strategy={self.strategy_name} received trade without event_id"
            )
        if trade.strategy_id != self.strategy_name:
            self.logger.error(
                f"[BaseStrategy] reject trade ownership mismatch "
                f"strategy={self.strategy_name} event_id={event_id} "
                f"source_strategy_id={trade.strategy_id or '<empty>'}"
            )
            raise ValueError(
                f"strategy={self.strategy_name} refused trade owned by "
                f"strategy_id={trade.strategy_id or '<empty>'}"
            )
        if not self._positions_loaded:
            self.logger.error(
                f"[BaseStrategy] reject trade before positions loaded "
                f"strategy={self.strategy_name} event_id={event_id}"
            )
            raise RuntimeError(
                f"strategy={self.strategy_name} positions must be loaded before trades"
            )

        payload = self._trade_payload(trade)
        payload_json = json.dumps(
            payload,
            ensure_ascii=False,
            sort_keys=True,
            separators=(",", ":"),
        )
        payload_hash = hashlib.sha256(payload_json.encode("utf-8")).hexdigest()
        existing_hash = self.trade_event_payload_hashes.get(event_id)
        if existing_hash is not None:
            if existing_hash != payload_hash:
                self.logger.error(
                    f"[BaseStrategy] trade event payload conflict "
                    f"strategy={self.strategy_name} event_id={event_id}"
                )
                raise TradeEventConflictError(
                    f"strategy={self.strategy_name} event_id={event_id} "
                    "was reused with a different payload"
                )
            duplicate_count = self.duplicate_trade_event_counts.get(event_id, 0) + 1
            self.duplicate_trade_event_counts[event_id] = duplicate_count
            self.logger.warning(
                f"[BaseStrategy] 忽略当前session重复成交 event_id={event_id} "
                f"duplicate_count={duplicate_count}"
            )
            return False

        store = self._get_state_store()

        positions_snapshot = (
            copy.deepcopy(self.long_positions),
            copy.deepcopy(self.short_positions),
            copy.deepcopy(self.trade_apply_counts),
        )
        with store.connect() as connection:
            connection.execute("BEGIN IMMEDIATE")
            try:
                stored_cursor = store.load_trade_cursor(
                    connection,
                    trade.gateway_name,
                )
                if trade.trade_cursor > 0 and stored_cursor is not None:
                    if trade.trade_cursor <= stored_cursor:
                        connection.rollback()
                        self.logger.debug(
                            f"[BaseStrategy] ignore trade at committed cursor "
                            f"strategy={self.strategy_name} gateway={trade.gateway_name} "
                            f"event_id={event_id} trade_cursor={trade.trade_cursor} "
                            f"stored_cursor={stored_cursor}"
                        )
                        return False
                self.on_trade(trade)
                self._normalize_symbol_position(trade.symbol)

                if trade.trade_cursor > 0:
                    store.store_trade_cursor(
                        connection,
                        trade.gateway_name,
                        trade.trade_cursor,
                    )
                connection.commit()
                self.processed_trade_event_ids.add(event_id)
                self.trade_event_payload_hashes[event_id] = payload_hash
                self.duplicate_trade_event_counts[event_id] = 0
                self._positions_saved = False
                self.logger.debug(
                    f"[BaseStrategy] committed trade cursor "
                    f"strategy={self.strategy_name} event_id={event_id} "
                    f"symbol={trade.symbol} trade_cursor={trade.trade_cursor}"
                )
                return True
            except Exception as exc:
                connection.rollback()
                (
                    self.long_positions,
                    self.short_positions,
                    self.trade_apply_counts,
                ) = positions_snapshot
                self.logger.error(
                    f"[BaseStrategy] rolled back trade and positions "
                    f"strategy={self.strategy_name} event_id={event_id} "
                    f"error={exc}"
                )
                raise

    def on_trade(self, trade: TradeData) -> None:
        """成交回调: 自动维护本地持仓字典"""
        trade_key = self._trade_key(trade)
        self.trade_apply_counts[trade_key] = self.trade_apply_counts.get(trade_key, 0) + 1
        before_pos = self._position_debug_snapshot(trade.symbol)
        self.logger.info(
            f"[BaseStrategy] before on_trade key={trade_key} "
            f"apply_count={self.trade_apply_counts[trade_key]} "
            f"symbol={trade.symbol} direction={trade.direction} "
            f"offset={trade.offset} volume={trade.volume} "
            f"long={before_pos['long']} short={before_pos['short']} "
            f"net={before_pos['net']} long_yd={before_pos['long_yesterday']} "
            f"short_yd={before_pos['short_yesterday']}"
        )

        trade_day = str(getattr(trade, "trading_day", "") or "").strip()
        if trade_day and self._trade_is_domestic_dce(trade):
            try:
                self._apply_domestic_trading_day(trade_day)
            except TradingDayError:
                self.logger.error(
                    f"[BaseStrategy] ignoring invalid trade trading day: {trade_day!r}"
                )

        if self._uses_dual_side_positions(trade.symbol):
            self._apply_dual_side_trade(trade)
        else:
            net_volume, net_yesterday, gateway_name = self._net_position_values(
                trade.symbol
            )
            signed_trade_volume = (
                trade.volume if trade.direction == Direction.BUY else -trade.volume
            )
            net_volume += signed_trade_volume
            if trade.offset == Offset.CLOSEYESTERDAY:
                net_yesterday += signed_trade_volume
            self._set_net_position(
                trade.symbol,
                net_volume,
                net_yesterday,
                gateway_name or trade.gateway_name,
            )

        after_pos = self._position_debug_snapshot(trade.symbol)
        self.logger.info(
            f"[BaseStrategy] after on_trade key={trade_key} "
            f"apply_count={self.trade_apply_counts[trade_key]} "
            f"symbol={trade.symbol} direction={trade.direction} "
            f"offset={trade.offset} volume={trade.volume} "
            f"long={after_pos['long']} short={after_pos['short']} "
            f"net={after_pos['net']} long_yd={after_pos['long_yesterday']} "
            f"short_yd={after_pos['short_yesterday']} "
            f"delta_long={after_pos['long'] - before_pos['long']} "
            f"delta_short={after_pos['short'] - before_pos['short']} "
            f"delta_net={after_pos['net'] - before_pos['net']}"
        )

    def _apply_dual_side_trade(self, trade: TradeData) -> None:
        """Apply an explicit open/close trade to independent long/short books."""
        if trade.offset == Offset.NONE:
            raise ValueError(
                f"dual-side position trade requires offset: "
                f"gateway={trade.gateway_name} symbol={trade.symbol}"
            )

        volume = int(trade.volume)
        if volume <= 0:
            raise ValueError(f"trade volume must be positive: {trade.volume!r}")

        if trade.offset == Offset.OPEN:
            positions = (
                self.long_positions
                if trade.direction == Direction.BUY
                else self.short_positions
            )
            position = positions.get(trade.symbol)
            if position is None:
                positions[trade.symbol] = PositionData(
                    symbol=trade.symbol,
                    direction=trade.direction,
                    volume=volume,
                    yesterday_volume=0,
                    gateway_name=(
                        trade.gateway_name or self.get_gateway(trade.symbol) or ""
                    ),
                )
            else:
                position.volume += volume
            return

        positions = (
            self.short_positions
            if trade.direction == Direction.BUY
            else self.long_positions
        )
        position = positions.get(trade.symbol)
        side = "short" if trade.direction == Direction.BUY else "long"
        if position is None or position.volume < volume:
            available = position.volume if position else 0
            raise ValueError(
                f"close exceeds {side} position: symbol={trade.symbol} "
                f"offset={trade.offset.value} close={volume} available={available}"
            )

        domestic_dce = self._trade_is_domestic_dce(trade)
        # RH_CN reports the exchange Close flag (1) as CLOSEYESTERDAY.
        # DCE closes are CLOSE and consume yesterday first, then today.
        domestic_close = domestic_dce and trade.offset in {
            Offset.CLOSE,
            Offset.CLOSEYESTERDAY,
        }

        if trade.offset == Offset.CLOSEYESTERDAY and not domestic_close:
            if position.yesterday_volume < volume:
                raise ValueError(
                    f"close yesterday exceeds {side} yesterday position: "
                    f"symbol={trade.symbol} close={volume} "
                    f"available={position.yesterday_volume}"
                )
            position.yesterday_volume -= volume
        elif trade.offset == Offset.CLOSETODAY:
            today_volume = position.volume - position.yesterday_volume
            if today_volume < volume:
                raise ValueError(
                    f"close today exceeds {side} today position: "
                    f"symbol={trade.symbol} close={volume} available={today_volume}"
                )
        elif trade.offset != Offset.CLOSE and not domestic_close:
            raise ValueError(f"unsupported trade offset: {trade.offset!r}")

        if domestic_close:
            # DCE CLOSE consumes yesterday first, then today.
            yd_closed = min(volume, position.yesterday_volume)
            position.yesterday_volume -= yd_closed
            position.volume -= volume
        else:
            position.volume -= volume
            position.yesterday_volume = min(
                position.yesterday_volume, position.volume
            )
        if position.volume == 0:
            positions.pop(trade.symbol, None)

    def on_account(self, account: AccountData) -> None:
        """资金回调"""
        pass

    def on_position(self, position: PositionData) -> None:
        """柜台持仓推送不再更新策略仓位，策略仓位以 positions.json + on_trade 为准。"""
        self.logger.debug(
            f"[BaseStrategy] 忽略外部持仓推送: symbol={position.symbol} "
            f"direction={position.direction} volume={position.volume} "
            f"gateway={position.gateway_name}"
        )

    # --- 持仓查询助手方法 ---
    def on_position_sync_done(
        self,
        gateway_name: str,
        query_id: str = "",
    ) -> None:
        """Called when a gateway finishes one position query snapshot."""
        pass

    def get_net_pos(self, symbol: str) -> int:
        """获取净持仓 (多头 - 空头)"""
        return self.pos_long(symbol) - self.pos_short(symbol)

    def pos_long(self, symbol: str) -> int:
        """获取指定合约的多头总持仓"""
        pos = self.long_positions.get(symbol)
        return pos.volume if pos else 0

    def pos_short(self, symbol: str) -> int:
        """获取指定合约的空头总持仓"""
        pos = self.short_positions.get(symbol)
        return pos.volume if pos else 0

    def yesterday_pos_long(self, symbol: str) -> int:
        """获取指定合约的多头昨仓"""
        pos = self.long_positions.get(symbol)
        return pos.yesterday_volume if pos else 0

    def yesterday_pos_short(self, symbol: str) -> int:
        """获取指定合约的空头昨仓"""
        pos = self.short_positions.get(symbol)
        return pos.yesterday_volume if pos else 0

    def get_gateway(self, symbol: str) -> Optional[str]:
        """Return the trading gateway for a canonical strategy symbol."""
        return self.symbol_gateway_map.get(symbol)

    def get_md_gateway(self, symbol: str) -> Optional[str]:
        """Return the market-data gateway for a canonical strategy symbol."""
        return self.symbol_md_gateway_map.get(symbol)

    def get_md_symbol(self, symbol: str) -> Optional[str]:
        route = self.instrument_routes.get(symbol)
        return route.md.symbol if route else None

    def get_td_symbol(self, symbol: str) -> Optional[str]:
        route = self.instrument_routes.get(symbol)
        return route.td.symbol if route else None

    def resolve_md_symbol(self, gateway_name: str, native_symbol: str) -> Optional[str]:
        return self._md_native_to_symbol.get(
            (str(gateway_name).strip().upper(), str(native_symbol).strip())
        )

    def resolve_td_symbol(self, gateway_name: str, native_symbol: str) -> Optional[str]:
        return self._td_native_to_symbol.get(
            (str(gateway_name).strip().upper(), str(native_symbol).strip())
        )

    def get_tick_size(self, symbol: str) -> Optional[float]:
        """获取 symbol 对应的 tick_size。未配置时返回 None。"""
        return self.symbol_tick_size_map.get(symbol)

    def gateways(self) -> List[str]:
        """Return trading gateways used for orders, positions, and recovery."""
        return list(dict.fromkeys(self.symbol_gateway_map.values()))

    def md_gateways(self) -> List[str]:
        """Return gateways used for market-data subscriptions."""
        return list(dict.fromkeys(self.symbol_md_gateway_map.values()))

    def symbols(self, gateway_name: str = None) -> List[str]:
        """Return canonical symbols, optionally filtered by trading gateway."""
        if gateway_name is None:
            return list(self._flat_symbols)

        normalized_gateway = gateway_name.strip().upper()
        return [
            symbol
            for symbol in self._flat_symbols
            if self.symbol_gateway_map[symbol] == normalized_gateway
        ]

    # --- 快捷动作接口 ---
    def send_order(self, 
                   symbol: str, 
                   direction: Direction,
                   offset: Offset = Offset.NONE,
                   price: float = 0.0, 
                   volume: int = 0, 
                   gateway_name: str = None) -> str:
        """统一发单接口"""
        # 自动路由 gateway
        gateway = gateway_name or self.get_gateway(symbol)
        if not gateway:
            self.logger.error(
                f"[BaseStrategy] symbol={symbol} 未在当前策略的 symbols 配置中绑定 gateway"
            )
            return ""

        if not isinstance(direction, Direction):
            raise TypeError(f"direction must be Direction, got {direction!r}")
        if not isinstance(offset, Offset):
            raise TypeError(f"offset must be Offset, got {offset!r}")

        if gateway == GatewayName.TAP.value:
            offset = Offset.NONE

        return self.engine.send_order(
            symbol,
            price,
            volume,
            direction,
            offset,
            gateway,
            strategy_id=self.strategy_name,
        )

    def cancel_order(self, order: OrderData, gateway_name: str = None) -> None:
        gateway = gateway_name or order.gateway_name or self.get_gateway(order.symbol)
        if not gateway:
            self.logger.error(
                f"[BaseStrategy] symbol={order.symbol} 未在当前策略的 symbols 配置中绑定 gateway"
            )
            return
        gateway_order = order
        if order.gateway_symbol and order.gateway_symbol != order.symbol:
            gateway_order = copy.copy(order)
            gateway_order.symbol = order.gateway_symbol
        self.engine.cancel_order(
            gateway_order,
            gateway,
            strategy_id=self.strategy_name,
        )

    def query_account(
        self,
        gateway_name: str = None,
        *,
        force_refresh: bool = True,
        max_age_ms: Optional[int] = None,
    ) -> None:
        # 如果未指定 gateway，则查询所有已配置的 gateway
        kwargs = {
            "force_refresh": force_refresh,
            "max_age_ms": max_age_ms,
        }
        if gateway_name:
            self.engine.query_account(gateway_name, **kwargs)
        else:
            for gw in self.gateways():
                self.engine.query_account(gw, **kwargs)

    def query_fund(
        self,
        gateway_name: str,
        *,
        force_refresh: bool = True,
        max_age_ms: Optional[int] = None,
    ):
        return self.engine.query_fund(
            gateway_name,
            force_refresh=force_refresh,
            max_age_ms=max_age_ms,
        )

    def query_position(
        self,
        symbol: str = "",
        gateway_name: str = None,
        query_id: str = "",
        *,
        force_refresh: bool = True,
        max_age_ms: Optional[int] = None,
    ) -> None:
        kwargs = {
            "force_refresh": force_refresh,
            "max_age_ms": max_age_ms,
        }
        gateway = gateway_name or (self.get_gateway(symbol) if symbol else None)
        if gateway:
            self.logger.info(f"[BaseStrategy]：{symbol}:{gateway} 开始查询持仓...")
            gateway_symbol = self.get_td_symbol(symbol) if symbol else ""
            self.engine.query_position(
                gateway_symbol or symbol,
                gateway,
                query_id=query_id,
                **kwargs,
            )
        elif symbol:
            self.logger.error(
                f"[BaseStrategy] symbol={symbol} 未在当前策略的 symbols 配置中绑定 gateway"
            )
        else:
            # 如果没传 symbol 也没传 gateway_name，遍历配置的所有 gateway
            for gw in self.gateways():
                self.logger.info(f"[BaseStrategy]：{gw} 开始查询持仓...")
                self.engine.query_position(symbol, gw, query_id=query_id, **kwargs)

    def query_order(
        self,
        symbol: str = "",
        status: Union[str, OrderQueryStatus] = OrderQueryStatus.PENDING,
        order_sys_id: str = "",
        gateway_name: str = None,
    ) -> None:
        gateway = gateway_name or (self.get_gateway(symbol) if symbol else None)
        if not gateway:
            self.logger.error(
                f"[BaseStrategy] 无法为 symbol={symbol or '<empty>'} 确定 gateway"
            )
            return
        gateway_symbol = self.get_td_symbol(symbol) if symbol else ""
        self.engine.query_order(gateway_symbol or symbol, status, order_sys_id, gateway)

    def save_config(self, config: "pd.Series", filename: str) -> None:
        """
        保存配置或数据到根目录下的 output/<strategy_name>/<filename>
        强制保存为 JSON 格式。
        """
        if not pd:
            self.logger.error("Pandas 未安装，无法保存 pd.Series 对象")
            return

        if not isinstance(config, pd.Series):
            self.logger.error(f"save_config 只接受 pd.Series 类型，当前类型: {type(config)}")
            return

        output_dir = os.path.join("output", self.strategy_name)
        is_first = False
        if not os.path.exists(output_dir):
            is_first = True
            os.makedirs(output_dir, exist_ok=True)
            
        # 强制使用 .json 后缀
        base_name = os.path.splitext(filename)[0]
        file_path = os.path.join(output_dir, f"{base_name}.json")

        try:
            # 使用 orient='index' 确保保存为 键:值 格式
            config.to_json(file_path, indent=4, force_ascii=False, orient='index')
            if is_first:
                self.logger.info(f"配置已成功创建 JSON: {file_path}")
            else:
                self.logger.info(f"配置已成功保存到 JSON: {file_path}")
        except Exception as e:
            self.logger.error(f"保存配置失败 ({file_path}): {e}")

    def load_config(self, filename: str, *args, **kwargs) -> "pd.Series":
        """
        从 output/<strategy_name>/<filename> 加载配置，返回 pd.Series。
        强制作为 JSON 读取。如果文件不存在或加载失败，返回空的 pd.Series。
        """
        if not pd:
            self.logger.error("Pandas 未安装，无法返回 pd.Series 对象")
            return None

        # 强制使用 .json 后缀
        base_name = os.path.splitext(filename)[0]
        file_path = os.path.join("output", self.strategy_name, f"{base_name}.json")
        
        if not os.path.exists(file_path):
            return pd.Series(dtype='object')

        try:
            # read_json 返回 Series
            return pd.read_json(file_path, typ='series', *args, **kwargs)
        except Exception as e:
            self.logger.error(f"加载配置失败 ({file_path}): {e}")
            return pd.Series(dtype='object')
