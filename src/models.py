from dataclasses import dataclass
from typing import Optional
from enum import Enum


class GatewayName(str, Enum):
    ATP = "ATP"
    CTP = "CTP"
    RH_CN = "RH_CN"
    RH_GLOBAL = "RH_GLOBAL"
    TAP = "TAP"
    IB_PROXY = "IB_PROXY"
    LME = "LME"


class EngineEventType(str, Enum):
    TICK = "TICK"
    ORDER = "ORDER"
    TRADE = "TRADE"
    ACCOUNT = "ACCOUNT"
    POSITION = "POSITION"
    ACCOUNT_SYNC_DONE = "ACCOUNT_SYNC_DONE"
    POSITION_SYNC_DONE = "POSITION_SYNC_DONE"
    POSITION_QUERY_SYNC_DONE = "POSITION_QUERY_SYNC_DONE"
    TRADE_RECOVERY = "TRADE_RECOVERY"


class OrderQueryStatus(str, Enum):
    ALL = "all"
    PENDING = "pending"
    SUBMITTED = "submitted"
    PARTTRADED = "parttraded"
    TRADED = "traded"
    CANCELLED = "cancelled"
    REJECTED = "rejected"


class Direction(Enum):
    BUY = "BUY"
    SELL = "SELL"

class Offset(Enum):
    OPEN = "OPEN"
    CLOSE = "CLOSE"
    CLOSETODAY = "CLOSETODAY"
    CLOSEYESTERDAY = "CLOSEYESTERDAY"
    NONE = "NONE"

class Status(Enum):
    SUBMITTED = "SUBMITTED"
    TRADED = "TRADED"
    PARTTRADED = "PARTTRADED"
    CANCELLED = "CANCELLED"
    REJECTED = "REJECTED"
    UNKNOWN = "UNKNOWN"

@dataclass
class OrderStatus:
    value: Status
    msg: str = ""

@dataclass
class TickData:
    symbol: str
    exchange: str
    last_price: float
    volume: int
    open_interest: float
    upper_limit: float
    lower_limit: float
    update_time: str
    update_millisec: int # Exchange timestamp in milliseconds since epoch
    int_time: int        # Human-readable time in HHMMSSmmm format
    local_time: int = 0  # Receipt timestamp in milliseconds since epoch
    bid_price_1: float = 0.0
    bid_volume_1: int = 0
    ask_price_1: float = 0.0
    ask_volume_1: int = 0
    gateway_name: str = ""
    gateway_symbol: str = ""

@dataclass
class OrderData:
    symbol: str
    exchange: str
    order_id: str
    direction: Direction
    offset: Offset
    price: float
    volume: int
    traded: int
    status: OrderStatus
    order_ref: str
    gateway_name: str = ""
    front_id: int = 0
    session_id: int = 0
    account_id: str = ""
    client_id: str = ""
    strategy_id: str = ""
    client_order_id: str = ""
    broker_order_id: str = ""
    gateway_symbol: str = ""

@dataclass
class TradeData:
    symbol: str
    exchange: str
    trade_id: str
    order_id: str
    direction: Direction
    offset: Offset
    price: float
    volume: int
    trade_time: str
    gateway_name: str = ""
    event_id: str = ""
    account_id: str = ""
    client_id: str = ""
    strategy_id: str = ""
    trading_day: str = ""
    trade_cursor: int = 0
    gateway_symbol: str = ""

@dataclass
class AccountData:
    account_id: str
    balance: float
    frozen: float
    available: float
    gateway_name: str = ""
    currency: str = ""

@dataclass
class PositionData:
    symbol: str
    direction: Direction
    volume: int
    yesterday_volume: int = 0
    gateway_name: str = ""
    account_id: str = ""
    is_query_snapshot: bool = False
    query_id: str = ""
    gateway_symbol: str = ""
