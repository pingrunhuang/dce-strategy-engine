from enum import Enum

from src.models import Status, Offset, Direction


TRUE_VALUES = frozenset({"1", "true", "yes", "on"})

DEFAULT_GATEWAY_TIMEOUT_SECONDS = 10
CTP_TRADING_DAY_ROLLOVER_SECONDS = 12 * 60 * 60
IB_PROXY_COMMAND_TIMEOUT_MS = 5000
IB_PROXY_POLL_TIMEOUT_MS = 1000
IB_PROXY_HEARTBEAT_INTERVAL_SECONDS = 10
IB_DISPLAY_TIMEZONE_OFFSET_HOURS = 8


class IbProxyAction(str, Enum):
    PING = "ping"
    SUBSCRIBE_MARKET_DATA = "subscribe_market_data"
    PLACE_ORDER = "place_order"
    CANCEL_ORDER = "cancel_order"
    GET_ACCOUNT = "get_account"
    GET_POSITIONS = "get_positions"
    GET_ORDERS = "get_orders"
    GET_TRADES = "get_trades"
    GET_TRADE_CURSOR = "get_trade_cursor"


class IbProxyTopic(str, Enum):
    MARKET_DATA = "marketdata."
    ACCOUNT = "account."
    PORTFOLIO = "portfolio."
    PORTFOLIO_SYNC_DONE = "portfolio_sync_done."
    EXECUTIONS = "executions."
    ORDERS = "orders."
    # Flat JSON body, not a CTP {event, data} envelope. Exact topic, no prefix dot.
    STATUS = "status.IB"


class IbProxyTopicMode(str, Enum):
    CON_ID = "conid"


class IbProxyResponseStatus(str, Enum):
    SUCCESS = "success"


class IbSecurityType(str, Enum):
    STOCK = "STK"
    FUTURE = "FUT"
    CASH = "CASH"
    CRYPTO = "CRYPTO"


class IbOrderType(str, Enum):
    LIMIT = "LMT"
    MARKET = "MKT"


class IbExecutionSide(str, Enum):
    BOUGHT = "BOT"


class IbAccountTag(str, Enum):
    NET_LIQUIDATION = "NetLiquidation"
    AVAILABLE_FUNDS = "AvailableFunds"


class CtpPositionDate(str, Enum):
    TODAY = "1"
    HISTORY = "2"


CTP_POSITION_DIRECTION_MAP = {
    "2": Direction.BUY,
    "3": Direction.SELL,
}

# --- CTP Constants Mappings ---
CTP_STATUS_MAP = {
    '0': Status.TRADED,
    '1': Status.PARTTRADED,
    '2': Status.PARTTRADED,
    '3': Status.SUBMITTED,
    '4': Status.CANCELLED,
    '5': Status.CANCELLED,
    'a': Status.REJECTED
}

CTP_DIRECTION_MAP = {
    '0': Direction.BUY,
    '1': Direction.SELL
}

CTP_OFFSET_MAP = {
    '0': Offset.OPEN,
    '1': Offset.CLOSE,
    '3': Offset.CLOSETODAY,
    '4': Offset.CLOSEYESTERDAY
}
