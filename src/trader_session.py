"""Shared trader-session halt checks for proxy status events.

CTP-family proxies publish these names on the existing status topic
(``status.<gateway>``). TAP and ATP use the same ``status`` field when they
emit an equivalent trader-session event. IB publishes the same names on
``status.IB`` as a flat JSON object; that object is the status payload.
Market-data statuses are not included: a quote disconnect must not hard-stop
the engine.
"""

from typing import Any, Dict


TRADER_SESSION_HALT_STATUSES = frozenset(
    {
        "TD_DISCONNECTED",
        "TD_AUTH_FAILED",
        "TD_LOGIN_FAILED",
        "SETTLEMENT_CONFIRM_FAILED",
    }
)


def is_trader_session_halt_status(status: Any) -> bool:
    return str(status or "").strip().upper() in TRADER_SESSION_HALT_STATUSES


def trader_session_halt_reason(status: str, data: Dict[str, Any]) -> str:
    normalized = str(status or "").strip().upper()
    parts = [normalized]
    reason = data.get("reason", "")
    message = data.get("message", "")
    if reason not in ("", None):
        parts.append(f"reason={reason}")
    if message not in ("", None) and str(message) != str(reason):
        parts.append(f"message={message}")
    return " ".join(parts)


def engine_halted(engine: Any) -> bool:
    return getattr(engine, "halted", False) is True


def gateway_trading_halted(gateway: Any) -> bool:
    if getattr(gateway, "_trader_session_halted", False) is True:
        return True
    return engine_halted(getattr(gateway, "engine", None))


def abort_gateway_retries(gateway: Any) -> None:
    """Stop reconnect loops and refuse further session resume on one gateway."""
    gateway._trader_session_halted = True
    if hasattr(gateway, "connected"):
        gateway.connected = False
    for attr in ("stop_event", "_stop_event"):
        event = getattr(gateway, attr, None)
        setter = getattr(event, "set", None)
        if callable(setter):
            setter()
    instance_attrs = getattr(gateway, "__dict__", {})
    if isinstance(instance_attrs, dict) and "active" in instance_attrs:
        gateway.active = False


def latch_trader_session_halt(
    gateway: Any,
    status: str,
    data: Dict[str, Any],
) -> None:
    abort_gateway_retries(gateway)
    reason = trader_session_halt_reason(
        status,
        data if isinstance(data, dict) else {},
    )
    prefix = getattr(
        gateway,
        "_log_prefix",
        f"[{getattr(gateway, 'gateway_name', 'gateway')}]",
    )
    gateway.logger.error(
        f"{prefix} Trader session not ready; hard-stopping engine: {reason}"
    )
    halt = getattr(gateway.engine, "halt_trader_session", None)
    if callable(halt):
        halt(gateway.gateway_name, reason)
        return
    gateway.engine.fail_gateway(gateway.gateway_name, reason)


def mark_session_ready(gateway: Any) -> bool:
    """Mark the gateway connected again. A latched halt always refuses."""
    if gateway_trading_halted(gateway):
        gateway.connected = False
        return False
    gateway.connected = True
    if hasattr(gateway, "reconnect_attempts"):
        gateway.reconnect_attempts = 0
    return True


def refuse_if_halted(gateway: Any, action: str) -> bool:
    if not gateway_trading_halted(gateway):
        return False
    prefix = getattr(
        gateway,
        "_log_prefix",
        f"[{getattr(gateway, 'gateway_name', 'gateway')}]",
    )
    gateway.connected = False
    gateway.logger.error(
        f"{prefix} {action} refused: trader session halt is latched"
    )
    return True
