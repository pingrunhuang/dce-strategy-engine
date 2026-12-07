import asyncio
import base64
import binascii
import hashlib
import hmac
import secrets
import time
from fastapi import FastAPI, Request, WebSocket, WebSocketDisconnect
from fastapi.responses import HTMLResponse, JSONResponse
from fastapi.staticfiles import StaticFiles
from fastapi.middleware.cors import CORSMiddleware
import uvicorn
import os
import json
import re
import configparser
from collections import defaultdict
from contextlib import asynccontextmanager
from typing import Any, List
from datetime import datetime


@asynccontextmanager
async def lifespan(app: FastAPI):
    tasks = [
        asyncio.create_task(log_broadcaster()),
        asyncio.create_task(heartbeat()),
    ]
    try:
        yield
    finally:
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)


app = FastAPI(lifespan=lifespan)

SESSION_COOKIE_NAME = "monitor_session"
DEFAULT_SESSION_MAX_AGE_SECONDS = 7 * 24 * 60 * 60


def _monitor_auth_credentials() -> tuple[str, str] | None:
    username = os.getenv("MONITOR_AUTH_USER")
    password = os.getenv("MONITOR_AUTH_PASSWORD")
    if not username or not password:
        return None
    return username, password


def _monitor_session_secret() -> bytes | None:
    value = os.getenv("MONITOR_SESSION_SECRET")
    if not value or len(value) < 32:
        return None
    return value.encode("utf-8")


def _monitor_session_max_age() -> int:
    raw_value = os.getenv("MONITOR_SESSION_MAX_AGE", "")
    try:
        value = int(raw_value)
    except ValueError:
        return DEFAULT_SESSION_MAX_AGE_SECONDS
    return value if value > 0 else DEFAULT_SESSION_MAX_AGE_SECONDS


def _monitor_public_path() -> str:
    value = os.getenv("MONITOR_PUBLIC_PATH", "").strip()
    if not value or value == "/":
        return ""
    if not value.startswith("/"):
        value = "/" + value
    return value.rstrip("/")


def _monitor_cookie_path() -> str:
    return _monitor_public_path() or "/"


def _credentials_match(username: str, password: str) -> bool:
    credentials = _monitor_auth_credentials()
    if credentials is None:
        return True
    expected_username, expected_password = credentials
    return (
        secrets.compare_digest(username, expected_username)
        and secrets.compare_digest(password, expected_password)
    )


def _base64url_encode(value: bytes) -> str:
    return base64.urlsafe_b64encode(value).rstrip(b"=").decode("ascii")


def _base64url_decode(value: str) -> bytes:
    padding = "=" * (-len(value) % 4)
    return base64.urlsafe_b64decode(value + padding)


def _create_session_token(username: str, now: int | None = None) -> str:
    secret = _monitor_session_secret()
    if secret is None:
        raise RuntimeError("MONITOR_SESSION_SECRET must contain at least 32 characters")

    issued_at = int(time.time()) if now is None else now
    payload = {
        "username": username,
        "iat": issued_at,
        "exp": issued_at + _monitor_session_max_age(),
    }
    encoded_payload = _base64url_encode(
        json.dumps(payload, separators=(",", ":"), sort_keys=True).encode("utf-8")
    )
    signature = hmac.new(
        secret,
        encoded_payload.encode("ascii"),
        hashlib.sha256,
    ).digest()
    return f"{encoded_payload}.{_base64url_encode(signature)}"


def _validate_session_token(
    token: str | None,
    now: int | None = None,
) -> dict[str, Any] | None:
    if not token:
        return None
    secret = _monitor_session_secret()
    credentials = _monitor_auth_credentials()
    if secret is None or credentials is None:
        return None

    try:
        encoded_payload, encoded_signature = token.split(".", 1)
        supplied_signature = _base64url_decode(encoded_signature)
        expected_signature = hmac.new(
            secret,
            encoded_payload.encode("ascii"),
            hashlib.sha256,
        ).digest()
        if not hmac.compare_digest(supplied_signature, expected_signature):
            return None
        payload = json.loads(_base64url_decode(encoded_payload).decode("utf-8"))
        current_time = int(time.time()) if now is None else now
        if not isinstance(payload, dict) or int(payload.get("exp", 0)) <= current_time:
            return None
        if not secrets.compare_digest(
            str(payload.get("username", "")),
            credentials[0],
        ):
            return None
    except (ValueError, TypeError, UnicodeDecodeError, binascii.Error, json.JSONDecodeError):
        return None
    return payload


def _request_uses_https(request: Request) -> bool:
    forwarded_proto = request.headers.get("x-forwarded-proto", "")
    return request.url.scheme == "https" or forwarded_proto.split(",", 1)[0].strip() == "https"


def _is_public_path(path: str) -> bool:
    return path in {"/", "/ui", "/ping", "/api/auth/login", "/api/auth/status"} or path.startswith("/ui/")


@app.middleware("http")
async def require_monitor_auth(request: Request, call_next):
    if _is_public_path(request.url.path) or _monitor_auth_credentials() is None:
        return await call_next(request)
    if _validate_session_token(request.cookies.get(SESSION_COOKIE_NAME)) is None:
        return JSONResponse(
            {"detail": "Authentication required"},
            status_code=401,
            headers={"Cache-Control": "no-store"},
        )
    return await call_next(request)

# Add CORS Middleware to allow all origins
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

# Categorized history buffer (dynamically adds strategy-name keys)
LOG_BUFFER = defaultdict(list)
LOG_BUFFER.update({"ALL": [], "ENGINE": [], "MARKET": []})
MAX_BUFFER = 200

# Log directory to monitor
LOGS_DIR = "logs"

class ConnectionManager:
    def __init__(self):
        self.active_connections: List[WebSocket] = []

    async def connect(self, websocket: WebSocket):
        await websocket.accept()
        self.active_connections.append(websocket)
        print(f"[Web Server] WebSocket connected from {websocket.client.host}. Total: {len(self.active_connections)}")

        # Send history buffer immediately on connect
        for log_entry in LOG_BUFFER["ALL"]:
            await websocket.send_text(json.dumps(log_entry))

    def disconnect(self, websocket: WebSocket):
        if websocket in self.active_connections:
            self.active_connections.remove(websocket)
            print(f"[Web Server] WebSocket disconnected. Remaining: {len(self.active_connections)}")

    async def broadcast(self, log_entry: dict):
        message = json.dumps(log_entry)
        for connection in self.active_connections:
            try:
                await connection.send_text(message)
            except Exception:
                pass

manager = ConnectionManager()

_LOG_PATTERN = re.compile(r"^\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2} - (\S+) - ")

def categorize_log(msg: str) -> str:
    """Categorize a log line by extracting the logger name.

    Returns:
        'ENGINE' or 'MARKET' for trading_engine logs,
        or the logger name itself for strategy-specific logs.
    """
    m = _LOG_PATTERN.match(msg)
    logger_name = m.group(1) if m else ""

    if logger_name == "trading_engine":
        # Remove the logger name prefix to avoid false keyword matches
        body = msg[m.end():] if m else msg
        upper = body.upper()
        if any(k in upper for k in ["[CTP", "GATEWAY", "API"]):
            return "ENGINE"
        if "收到行情" in body or "TICK" in upper:
            return "MARKET"
        return "ENGINE"

    if logger_name:
        return logger_name

    return "STRATEGY"

async def log_broadcaster():
    """Background task to tail all log files in logs/ and broadcast to WS."""
    print(f"[Web Server] Starting log monitoring on {LOGS_DIR}/")

    # Track file positions: path -> file handle
    file_handles: dict = {}
    file_positions: dict = {}

    # Wait for the log directory to exist
    while not os.path.isdir(LOGS_DIR):
        await asyncio.sleep(1)

    while True:
        try:
            # Discover log files
            current_files = set()
            if os.path.isdir(LOGS_DIR):
                for entry in os.listdir(LOGS_DIR):
                    if entry.endswith(".log"):
                        current_files.add(os.path.join(LOGS_DIR, entry))

            # Open new files
            for path in sorted(current_files):
                if path not in file_handles:
                    try:
                        f = open(path, "r", encoding="utf-8")
                        f.seek(0, os.SEEK_END)
                        file_handles[path] = f
                        print(f"[Web Server] Now monitoring: {path}")
                    except IOError:
                        pass

            # Close removed files
            for path in list(file_handles.keys()):
                if path not in current_files:
                    try:
                        file_handles[path].close()
                    except IOError:
                        pass
                    del file_handles[path]

            # Read new lines from all tracked files
            for path, f in list(file_handles.items()):
                try:
                    while True:
                        line = f.readline()
                        if not line:
                            break

                        raw_msg = line.strip()
                        if not raw_msg:
                            continue

                        category = categorize_log(raw_msg)

                        log_entry = {
                            "time": datetime.now().strftime("%H:%M:%S"),
                            "category": category,
                            "content": raw_msg
                        }

                        # Update history buffers
                        for key in ["ALL", category]:
                            LOG_BUFFER[key].append(log_entry)
                            if len(LOG_BUFFER[key]) > MAX_BUFFER:
                                LOG_BUFFER[key].pop(0)

                        # Push to all open browsers
                        if manager.active_connections:
                            await manager.broadcast(log_entry)
                except IOError:
                    # File might have been rotated/deleted
                    try:
                        file_handles[path].close()
                    except IOError:
                        pass
                    del file_handles[path]

        except Exception as e:
            print(f"[Web Server] log_broadcaster error: {e}")

        await asyncio.sleep(0.25)


async def heartbeat():
    while True:
        await asyncio.sleep(5)
        if manager.active_connections:
            await manager.broadcast({
                "time": datetime.now().strftime("%H:%M:%S"),
                "category": "ENGINE",
                "content": "[SYSTEM] Heartbeat - Server is alive"
            })

@app.get("/ping")
async def ping():
    return JSONResponse({"status": "ok", "time": str(datetime.now())})


@app.get("/api/auth/status")
async def auth_status(request: Request):
    auth_required = _monitor_auth_credentials() is not None
    authenticated = not auth_required or _validate_session_token(
        request.cookies.get(SESSION_COOKIE_NAME)
    ) is not None
    return JSONResponse(
        {
            "authenticated": authenticated,
            "auth_required": auth_required,
        },
        headers={"Cache-Control": "no-store"},
    )


@app.post("/api/auth/login")
async def auth_login(request: Request):
    try:
        body = await request.json()
    except (ValueError, json.JSONDecodeError):
        body = {}

    username = str(body.get("username", "")) if isinstance(body, dict) else ""
    password = str(body.get("password", "")) if isinstance(body, dict) else ""
    if not _credentials_match(username, password):
        return JSONResponse(
            {"detail": "Invalid username or password"},
            status_code=401,
            headers={"Cache-Control": "no-store"},
        )

    credentials = _monitor_auth_credentials()
    if credentials is None:
        return JSONResponse(
            {"authenticated": True, "expires_in": None},
            headers={"Cache-Control": "no-store"},
        )
    try:
        token = _create_session_token(credentials[0])
    except RuntimeError as exc:
        return JSONResponse(
            {"detail": str(exc)},
            status_code=503,
            headers={"Cache-Control": "no-store"},
        )

    max_age = _monitor_session_max_age()
    response = JSONResponse(
        {"authenticated": True, "expires_in": max_age},
        headers={"Cache-Control": "no-store"},
    )
    response.set_cookie(
        key=SESSION_COOKIE_NAME,
        value=token,
        max_age=max_age,
        httponly=True,
        secure=_request_uses_https(request),
        samesite="lax",
        path=_monitor_cookie_path(),
    )
    return response


@app.post("/api/auth/logout")
async def auth_logout(request: Request):
    response = JSONResponse(
        {"authenticated": False},
        headers={"Cache-Control": "no-store"},
    )
    response.delete_cookie(
        key=SESSION_COOKIE_NAME,
        path=_monitor_cookie_path(),
        secure=_request_uses_https(request),
        httponly=True,
        samesite="lax",
    )
    return response

static_path = os.path.join(os.path.dirname(__file__), "static")
app.mount("/ui", StaticFiles(directory=static_path), name="static")

@app.get("/")
async def get():
    index_file = os.path.join(static_path, "index.html")
    if os.path.exists(index_file):
        with open(index_file, "r", encoding="utf-8") as f:
            html = f.read().replace(
                "__MONITOR_PUBLIC_PATH__",
                json.dumps(_monitor_public_path()),
            )
            return HTMLResponse(html)
    return HTMLResponse("UI file not found", status_code=404)

@app.websocket("/ws/logs")
async def websocket_endpoint(websocket: WebSocket):
    credentials = _monitor_auth_credentials()
    session = None
    if credentials is not None:
        session = _validate_session_token(websocket.cookies.get(SESSION_COOKIE_NAME))
    if credentials is not None and session is None:
        await websocket.close(code=1008)
        return
    await manager.connect(websocket)
    try:
        while True:
            if session is None:
                await websocket.receive_text()
                continue
            seconds_until_expiry = int(session["exp"]) - int(time.time())
            if seconds_until_expiry <= 0:
                await websocket.close(code=1008)
                break
            await asyncio.wait_for(
                websocket.receive_text(),
                timeout=seconds_until_expiry,
            )
    except asyncio.TimeoutError:
        await websocket.close(code=1008)
    except WebSocketDisconnect:
        manager.disconnect(websocket)
    except Exception:
        manager.disconnect(websocket)
    finally:
        manager.disconnect(websocket)


# ── Spread Monitor API ──────────────────────────────────────────────
SPREAD_DIR = os.path.join("output", "SpreadMonitor")
SPREAD_CONFIG_PATH = os.path.join(SPREAD_DIR, "config.json")


def _get_history_path(pair_name: str) -> str:
    """Build the history file path for a given pair name."""
    # Sanitise to prevent path traversal
    safe = pair_name.replace("/", "_").replace("\\", "_").replace("..", "_")
    return os.path.join(SPREAD_DIR, f"spread_history_{safe}.json")


def _sanitize_pair_name(name: str) -> str:
    return re.sub(r"[^a-zA-Z0-9_-]", "_", name)


def _load_pair_metadata() -> dict:
    """Load pair display names and symbols from the SpreadMonitor config."""
    try:
        with open(SPREAD_CONFIG_PATH, "r", encoding="utf-8") as f:
            config = json.load(f)
    except (FileNotFoundError, json.JSONDecodeError, OSError):
        return {}

    raw_pairs = config.get("pairs")
    if not isinstance(raw_pairs, list):
        symbols = config.get("symbols")
        raw_pairs = (
            [{"name": "default", "symbols": symbols}]
            if isinstance(symbols, dict)
            else []
        )

    metadata = {}
    for pair in raw_pairs:
        name = pair.get("name")
        symbols = pair.get("symbols")
        if not name or not isinstance(symbols, dict):
            continue

        legs = {}
        stat_labels = {}
        for key, suffix in (
            ("leg1", "price"),
            ("leg2", "price"),
            ("fx", "rate"),
        ):
            entry = symbols.get(key)
            if not isinstance(entry, dict) or not entry.get("symbol"):
                continue
            symbol = entry["symbol"]
            legs[key] = symbol
            label = str(entry.get("label", key)).lower()
            stat_labels[f"{label}_{suffix}"] = symbol

        pair_id = _sanitize_pair_name(str(name))
        metadata[pair_id] = {
            "id": pair_id,
            "name": str(name),
            "symbols": legs,
            "stat_labels": stat_labels,
        }
    return metadata


def _discover_pairs() -> list:
    """Discover pairs and enrich them with configured display metadata."""
    import glob
    metadata = _load_pair_metadata()
    history_pair_ids = set()
    pattern = os.path.join(SPREAD_DIR, "spread_history_*.json")
    for path in glob.glob(pattern):
        basename = os.path.basename(path)
        # Extract pair name: spread_history_<name>.json
        pair_id = basename[len("spread_history_"):-len(".json")]
        history_pair_ids.add(pair_id)

    pair_ids = history_pair_ids | set(metadata)
    return [
        metadata.get(pair_id, {
            "id": pair_id,
            "name": pair_id.replace("_", " "),
            "symbols": {},
            "stat_labels": {},
        })
        for pair_id in sorted(pair_ids)
    ]


@app.get("/api/spread/pairs")
async def get_spread_pairs():
    """Return pair titles and symbol metadata for the chart UI."""
    return JSONResponse(_discover_pairs())


@app.get("/api/spread/{pair_name}")
async def get_spread_history(pair_name: str):
    """Return the full spread time-series history for a pair."""
    try:
        with open(_get_history_path(pair_name), "r", encoding="utf-8") as f:
            data = json.load(f)
        return JSONResponse(data)
    except (FileNotFoundError, json.JSONDecodeError):
        return JSONResponse([])


@app.get("/api/spread/{pair_name}/latest")
async def get_spread_latest(pair_name: str):
    """Return only the most recent spread data point for a pair."""
    try:
        with open(_get_history_path(pair_name), "r", encoding="utf-8") as f:
            data = json.load(f)
        if data:
            return JSONResponse(data[-1])
        return JSONResponse(None)
    except (FileNotFoundError, json.JSONDecodeError):
        return JSONResponse(None)


# ── Balance Monitor API ─────────────────────────────────────────────
BALANCE_DIR = os.path.join("output", "BalanceMonitor")
BALANCE_CONFIG_PATH = os.path.join(BALANCE_DIR, "config.json")
BALANCE_TOTAL_ID = "TOTAL"
BALANCE_DASHBOARD_LATEST_SUCCESS_PATH = os.path.join(
    BALANCE_DIR,
    "latest_success.json",
)
BALANCE_DASHBOARD_STATUS_PATH = os.path.join(BALANCE_DIR, "status.json")
BALANCE_DASHBOARD_MANUAL_INPUTS_PATH = os.path.join(
    BALANCE_DIR,
    "manual_inputs.json",
)
BALANCE_DASHBOARD_ROOTS = {
    "BalanceMonitor": BALANCE_DIR,
    "CtpTapBalanceMonitor": os.path.join("output", "CtpTapBalanceMonitor"),
    "RhBalanceMonitor": os.path.join("output", "RhBalanceMonitor"),
}
STRATEGY_CONFIG_PATH = os.getenv("STRATEGY_CONFIG", "config.ini")
BALANCE_DASHBOARD_CATALOG = {
    "BalanceMonitor": {
        "id": "BalanceMonitor",
        "navName": "PnL / Balance",
        "title": "PnL / Balance 和风险度监控",
        "totalFormula": "CTP + IB * USD.CNH",
    },
    "CtpTapBalanceMonitor": {
        "id": "CtpTapBalanceMonitor",
        "navName": "CTP / TAP Balance",
        "title": "CTP / TAP 和风险度监控",
        "totalFormula": "CTP + TAP * USD.CNH",
    },
    "RhBalanceMonitor": {
        "id": "RhBalanceMonitor",
        "navName": "RH CN / TAP Balance",
        "title": "RH CN / TAP 和风险度监控",
        "totalFormula": "RH_CN + TAP * USD.CNH",
    },
}
RMB_BALANCE_GATEWAYS = {"CTP", "RH_CN"}
GATEWAY_DISPLAY_LABELS = {"IB_PROXY": "IB"}


def _balance_dashboard_file(monitor_name: str, filename: str) -> str | None:
    if monitor_name == "BalanceMonitor":
        if filename == "latest_success.json":
            return BALANCE_DASHBOARD_LATEST_SUCCESS_PATH
        if filename == "status.json":
            return BALANCE_DASHBOARD_STATUS_PATH
        if filename == "manual_inputs.json":
            return BALANCE_DASHBOARD_MANUAL_INPUTS_PATH
    root = BALANCE_DASHBOARD_ROOTS.get(monitor_name)
    if not root:
        return None
    return os.path.join(root, filename)


def _balance_gateway_label(gateway: str) -> str:
    return GATEWAY_DISPLAY_LABELS.get(gateway, gateway)


def _load_named_balance_monitor_gateways(monitor_name: str) -> list[str]:
    config_path = _balance_dashboard_file(monitor_name, "config.json")
    if not config_path:
        return []
    data = _read_balance_dashboard_json(config_path, {})
    raw_gateways = data.get("gateways") if isinstance(data, dict) else []
    if not isinstance(raw_gateways, list):
        return []
    return list(dict.fromkeys(
        _safe_gateway_name(str(gateway))
        for gateway in raw_gateways
        if str(gateway).strip()
    ))


def _total_formula_for_gateways(gateways: list[str], fallback: str) -> str:
    if not gateways:
        return fallback
    parts = []
    for gateway in gateways:
        label = _balance_gateway_label(gateway)
        if gateway in RMB_BALANCE_GATEWAYS:
            parts.append(label)
        else:
            parts.append(f"{label} * USD.CNH")
    return " + ".join(parts)


def _enabled_balance_monitor_names() -> list[str]:
    catalog_names = list(BALANCE_DASHBOARD_CATALOG)
    if os.path.isfile(STRATEGY_CONFIG_PATH):
        parser = configparser.ConfigParser()
        parser.read(STRATEGY_CONFIG_PATH, encoding="utf-8")
        return [name for name in catalog_names if parser.has_section(name)]
    return [
        name
        for name in catalog_names
        if os.path.isfile(
            os.path.join(BALANCE_DASHBOARD_ROOTS[name], "config.json")
        )
    ]


def _list_balance_dashboards() -> list[dict]:
    dashboards = []
    for name in _enabled_balance_monitor_names():
        meta = BALANCE_DASHBOARD_CATALOG[name]
        gateways = _load_named_balance_monitor_gateways(name)
        dashboards.append({
            "id": meta["id"],
            "navName": meta["navName"],
            "title": meta["title"],
            "gateways": gateways,
            "totalFormula": _total_formula_for_gateways(
                gateways,
                meta["totalFormula"],
            ),
        })
    return dashboards


def _safe_gateway_name(gateway: str) -> str:
    return re.sub(r"[^A-Z0-9_-]", "", gateway.upper())


def _latest_balance_path(gateway: str, summary: bool = False):
    import glob

    safe_gateway = _safe_gateway_name(gateway)
    pattern = os.path.join(BALANCE_DIR, f"{safe_gateway}_*.json")
    filename_pattern = re.compile(
        rf"^{re.escape(safe_gateway)}_\d{{8}}"
        rf"{'_summary' if summary else ''}\.json$"
    )
    paths = [
        path
        for path in glob.glob(pattern)
        if filename_pattern.fullmatch(os.path.basename(path))
    ]
    return sorted(paths)[-1] if paths else None


def _configured_balance_gateways() -> list[str]:
    import glob

    gateways = set()
    try:
        with open(BALANCE_CONFIG_PATH, "r", encoding="utf-8") as file:
            config = json.load(file)
        raw_gateways = config.get("gateways", [])
        if isinstance(raw_gateways, list):
            gateways.update(_safe_gateway_name(str(g)) for g in raw_gateways)
    except (FileNotFoundError, json.JSONDecodeError, OSError):
        pass

    for path in glob.glob(os.path.join(BALANCE_DIR, "*_????????.json")):
        name = os.path.basename(path)
        gateways.add(name.rsplit("_", 1)[0])

    return sorted(g for g in gateways if g and g != BALANCE_TOTAL_ID)


def _discover_balance_gateways() -> list:
    gateways = _configured_balance_gateways()
    if not gateways:
        return []
    return [{
        "id": BALANCE_TOTAL_ID,
        "name": "Total Balance",
        "currency": "RMB",
        "gateways": gateways,
    }]


def _read_balance_history(gateway: str) -> list:
    path = _latest_balance_path(gateway)
    if not path:
        return []
    try:
        with open(path, "r", encoding="utf-8") as file:
            data = json.load(file)
        return data if isinstance(data, list) else []
    except (json.JSONDecodeError, OSError):
        return []


def _read_balance_latest(gateway: str) -> dict | None:
    latest_path = os.path.join(
        BALANCE_DIR,
        f"{_safe_gateway_name(gateway)}_latest.json",
    )
    try:
        with open(latest_path, "r", encoding="utf-8") as file:
            data = json.load(file)
        if isinstance(data, dict):
            return data
    except (FileNotFoundError, json.JSONDecodeError, OSError):
        pass

    history = _read_balance_history(gateway)
    return history[-1] if history and isinstance(history[-1], dict) else None


def _aggregate_balance_point(points: dict[str, dict]) -> dict | None:
    gateways = _configured_balance_gateways()
    if not gateways or any(gateway not in points for gateway in gateways):
        return None

    try:
        balances = {
            gateway: float(points[gateway]["balance_rmb"])
            for gateway in gateways
        }
        latest_point = max(
            (points[gateway] for gateway in gateways),
            key=lambda point: point["timestamp_ms"],
        )
    except (KeyError, TypeError, ValueError):
        return None

    result = {
        "timestamp_ms": latest_point["timestamp_ms"],
        "time": latest_point.get("time"),
        "gateway": BALANCE_TOTAL_ID,
        "currency": "RMB",
        "balance_rmb": round(sum(balances.values()), 4),
    }
    for gateway, balance in balances.items():
        result[f"{gateway.lower()}_balance_rmb"] = round(balance, 4)

    initial_balances = [
        points[gateway].get("initial_balance_rmb")
        for gateway in gateways
    ]
    if all(isinstance(value, (int, float)) for value in initial_balances):
        initial_total = round(sum(initial_balances), 4)
        result["initial_balance_rmb"] = initial_total
        result["net_profit_rmb"] = round(
            result["balance_rmb"] - initial_total,
            4,
        )
    return result


def _aggregate_balance_history() -> list:
    gateways = _configured_balance_gateways()
    histories = {
        gateway: _read_balance_history(gateway)
        for gateway in gateways
    }
    if not gateways or any(not histories[gateway] for gateway in gateways):
        return []

    points_by_timestamp = {}
    for gateway, history in histories.items():
        for point in history:
            if not isinstance(point, dict):
                continue
            timestamp = point.get("timestamp_ms")
            if isinstance(timestamp, (int, float)):
                points_by_timestamp.setdefault(timestamp, {})[gateway] = point

    totals = []
    for timestamp in sorted(points_by_timestamp):
        total = _aggregate_balance_point(points_by_timestamp[timestamp])
        if total is not None:
            totals.append(total)
    return totals


def _aggregate_balance_latest() -> dict | None:
    points = {}
    for gateway in _configured_balance_gateways():
        latest = _read_balance_latest(gateway)
        if latest is not None:
            points[gateway] = latest
    return _aggregate_balance_point(points)


def _aggregate_balance_summary() -> dict | None:
    summaries = []
    for gateway in _configured_balance_gateways():
        path = _latest_balance_path(gateway, summary=True)
        if not path:
            return None
        try:
            with open(path, "r", encoding="utf-8") as file:
                summary = json.load(file)
        except (json.JSONDecodeError, OSError):
            return None
        if not isinstance(summary, dict):
            return None
        summaries.append(summary)

    if not summaries:
        return None

    current_balances = [summary.get("current_balance_rmb") for summary in summaries]
    previous_balances = [summary.get("previous_balance_rmb") for summary in summaries]
    if not all(isinstance(value, (int, float)) for value in current_balances):
        return None

    previous_total = (
        round(sum(previous_balances), 4)
        if all(isinstance(value, (int, float)) for value in previous_balances)
        else None
    )
    current_total = round(sum(current_balances), 4)
    started_at = [
        summary.get("session_started_at")
        for summary in summaries
        if summary.get("session_started_at")
    ]
    ended_at = [
        summary.get("session_ended_at")
        for summary in summaries
        if summary.get("session_ended_at")
    ]
    return {
        "gateway": BALANCE_TOTAL_ID,
        "session_started_at": min(started_at) if started_at else None,
        "session_ended_at": max(ended_at) if ended_at else None,
        "previous_balance_rmb": previous_total,
        "current_balance_rmb": current_total,
        "net_profit_rmb": (
            round(current_total - previous_total, 4)
            if previous_total is not None
            else None
        ),
        "final_refresh_ok": all(
            summary.get("final_refresh_ok") is True for summary in summaries
        ),
    }


@app.get("/api/balance/gateways")
async def get_balance_gateways():
    return JSONResponse(_discover_balance_gateways())


@app.get("/api/balance/{gateway}")
async def get_balance_history(gateway: str):
    if _safe_gateway_name(gateway) == BALANCE_TOTAL_ID:
        return JSONResponse(_aggregate_balance_history())
    path = _latest_balance_path(gateway)
    if not path:
        return JSONResponse([])
    try:
        with open(path, "r", encoding="utf-8") as file:
            data = json.load(file)
        return JSONResponse(data if isinstance(data, list) else [])
    except (json.JSONDecodeError, OSError):
        return JSONResponse([])


@app.get("/api/balance/{gateway}/latest")
async def get_balance_latest(gateway: str):
    if _safe_gateway_name(gateway) == BALANCE_TOTAL_ID:
        return JSONResponse(_aggregate_balance_latest())
    path = _latest_balance_path(gateway)
    if not path:
        return JSONResponse(None)
    try:
        with open(path, "r", encoding="utf-8") as file:
            data = json.load(file)
        return JSONResponse(data[-1] if isinstance(data, list) and data else None)
    except (json.JSONDecodeError, OSError):
        return JSONResponse(None)


@app.get("/api/balance/{gateway}/summary")
async def get_balance_summary(gateway: str):
    if _safe_gateway_name(gateway) == BALANCE_TOTAL_ID:
        return JSONResponse(_aggregate_balance_summary())
    path = _latest_balance_path(gateway, summary=True)
    if not path:
        return JSONResponse(None)
    try:
        with open(path, "r", encoding="utf-8") as file:
            data = json.load(file)
        return JSONResponse(data if isinstance(data, dict) else None)
    except (json.JSONDecodeError, OSError):
        return JSONResponse(None)


# --- Balance Dashboard API ---
def _read_balance_dashboard_json(path: str, default):
    try:
        with open(path, "r", encoding="utf-8") as file:
            data = json.load(file)
        return data if isinstance(data, dict) else default
    except (FileNotFoundError, json.JSONDecodeError, OSError):
        return default


def _load_balance_manual_inputs(monitor_name: str = "BalanceMonitor") -> dict:
    manual_path = _balance_dashboard_file(monitor_name, "manual_inputs.json")
    if not manual_path:
        return {}
    data = _read_balance_dashboard_json(manual_path, {})
    return {
        "usd_cnh": data.get("usd_cnh", None),
        "yesterday_balance_rmb": data.get("yesterday_balance_rmb", None),
    }


def _parse_positive_number(value, field: str) -> float:
    try:
        parsed = float(value)
    except (TypeError, ValueError):
        raise ValueError(f"{field} must be numeric")
    if not parsed > 0:
        raise ValueError(f"{field} must be > 0")
    return parsed


def _parse_non_negative_number(value, field: str) -> float:
    try:
        parsed = float(value)
    except (TypeError, ValueError):
        raise ValueError(f"{field} must be numeric")
    if parsed < 0:
        raise ValueError(f"{field} must be >= 0")
    return parsed


def _atomic_write_json(path: str, data) -> None:
    import uuid

    os.makedirs(os.path.dirname(path), exist_ok=True)
    tmp_path = f"{path}.{uuid.uuid4().hex}.tmp"
    try:
        with open(tmp_path, "w", encoding="utf-8") as file:
            json.dump(data, file, indent=2, ensure_ascii=False)
            file.write("\n")
        os.replace(tmp_path, path)
    except Exception:
        if os.path.exists(tmp_path):
            try:
                os.remove(tmp_path)
            except OSError:
                pass
        raise


@app.get("/api/balance-dashboard")
async def list_balance_dashboards():
    return JSONResponse(_list_balance_dashboards())


@app.get("/api/balance-dashboard/latest")
async def get_balance_dashboard_latest():
    return await get_named_balance_dashboard_latest("BalanceMonitor")


@app.get("/api/balance-dashboard/{monitor_name}/latest")
async def get_named_balance_dashboard_latest(monitor_name: str):
    latest_path = _balance_dashboard_file(monitor_name, "latest_success.json")
    if not latest_path:
        return JSONResponse({"error": "unknown balance monitor"}, status_code=404)
    return JSONResponse(_read_balance_dashboard_json(latest_path, None))


@app.get("/api/balance-dashboard/status")
async def get_balance_dashboard_status():
    return await get_named_balance_dashboard_status("BalanceMonitor")


@app.get("/api/balance-dashboard/{monitor_name}/status")
async def get_named_balance_dashboard_status(monitor_name: str):
    status_path = _balance_dashboard_file(monitor_name, "status.json")
    if not status_path:
        return JSONResponse({"error": "unknown balance monitor"}, status_code=404)
    return JSONResponse(_read_balance_dashboard_json(status_path, None))


@app.get("/api/balance-dashboard/manual-inputs")
async def get_balance_dashboard_manual_inputs():
    return await get_named_balance_dashboard_manual_inputs("BalanceMonitor")


@app.get("/api/balance-dashboard/{monitor_name}/manual-inputs")
async def get_named_balance_dashboard_manual_inputs(monitor_name: str):
    if monitor_name not in BALANCE_DASHBOARD_ROOTS:
        return JSONResponse({"error": "unknown balance monitor"}, status_code=404)
    return JSONResponse(_load_balance_manual_inputs(monitor_name))


@app.post("/api/balance-dashboard/manual-inputs")
async def update_balance_dashboard_manual_inputs(payload: dict):
    return await update_named_balance_dashboard_manual_inputs(
        "BalanceMonitor",
        payload,
    )


@app.post("/api/balance-dashboard/{monitor_name}/manual-inputs")
async def update_named_balance_dashboard_manual_inputs(
    monitor_name: str,
    payload: dict,
):
    manual_path = _balance_dashboard_file(monitor_name, "manual_inputs.json")
    if not manual_path:
        return JSONResponse({"error": "unknown balance monitor"}, status_code=404)
    try:
        manual_inputs = {
            "usd_cnh": _parse_positive_number(payload.get("usd_cnh"), "usd_cnh"),
            "yesterday_balance_rmb": _parse_non_negative_number(
                payload.get("yesterday_balance_rmb"),
                "yesterday_balance_rmb",
            ),
        }
    except ValueError as exc:
        return JSONResponse({"error": str(exc)}, status_code=400)

    _atomic_write_json(manual_path, manual_inputs)
    return JSONResponse(manual_inputs)


# --- Position Monitor API ---
POSITION_DIR = os.path.join("output", "PositionMonitor")
POSITION_LATEST_SUCCESS_PATH = os.path.join(POSITION_DIR, "latest_success.json")
POSITION_STATUS_PATH = os.path.join(POSITION_DIR, "status.json")


def _read_position_json(path: str, default):
    try:
        with open(path, "r", encoding="utf-8") as file:
            data = json.load(file)
        return data if isinstance(data, dict) else default
    except (FileNotFoundError, json.JSONDecodeError, OSError):
        return default


@app.get("/api/positions/latest")
async def get_positions_latest():
    return JSONResponse(_read_position_json(POSITION_LATEST_SUCCESS_PATH, None))


@app.get("/api/positions/status")
async def get_positions_status():
    return JSONResponse(_read_position_json(POSITION_STATUS_PATH, None))


def start_web_server(port: int = 8000):
    # Set log_level to info for better debugging of handshakes
    uvicorn.run(app, host="0.0.0.0", port=port, log_level="info")

if __name__ == "__main__":
    start_web_server()
