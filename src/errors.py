class PositionFileMissingError(RuntimeError):
    """Raised after creating a missing strategy positions template."""


class MissingTradeEventIdError(ValueError):
    """Raised when a trade cannot participate in strict event-id deduplication."""


class TradeEventConflictError(RuntimeError):
    """Raised when one event id is reused for a different trade payload."""
