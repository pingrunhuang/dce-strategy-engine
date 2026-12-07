from fastapi.testclient import TestClient
from starlette.websockets import WebSocketDisconnect

from src.app import web_server


def _configure_auth(monkeypatch):
    monkeypatch.setenv("MONITOR_AUTH_USER", "admin")
    monkeypatch.setenv("MONITOR_AUTH_PASSWORD", "secret")
    monkeypatch.setenv("MONITOR_SESSION_SECRET", "test-session-secret-with-at-least-32-characters")
    monkeypatch.delenv("MONITOR_SESSION_MAX_AGE", raising=False)


def test_monitor_auth_disabled_without_credentials(monkeypatch):
    monkeypatch.delenv("MONITOR_AUTH_USER", raising=False)
    monkeypatch.delenv("MONITOR_AUTH_PASSWORD", raising=False)

    client = TestClient(web_server.app)
    assert client.get("/api/auth/status").json() == {
        "authenticated": True,
        "auth_required": False,
    }
    assert client.get("/api/spread/pairs").status_code == 200


def test_session_token_is_signed_and_expires_after_seven_days(monkeypatch):
    _configure_auth(monkeypatch)
    token = web_server._create_session_token("admin", now=1_000)

    session = web_server._validate_session_token(token, now=1_001)
    assert session is not None
    assert session["exp"] == 1_000 + 604_800
    assert web_server._validate_session_token(token, now=1_000 + 604_800) is None

    payload, signature = token.split(".", 1)
    replacement = "A" if signature[0] != "A" else "B"
    tampered_token = f"{payload}.{replacement}{signature[1:]}"
    assert web_server._validate_session_token(tampered_token, now=1_001) is None


def test_login_sets_persistent_cookie_and_logout_clears_it(monkeypatch):
    _configure_auth(monkeypatch)
    client = TestClient(web_server.app)

    assert client.get("/api/spread/pairs").status_code == 401
    assert client.post(
        "/api/auth/login",
        json={"username": "admin", "password": "wrong"},
    ).status_code == 401

    response = client.post(
        "/api/auth/login",
        json={"username": "admin", "password": "secret"},
    )
    assert response.status_code == 200
    set_cookie = response.headers["set-cookie"].lower()
    assert "max-age=604800" in set_cookie
    assert "httponly" in set_cookie
    assert "samesite=lax" in set_cookie
    assert client.get("/api/spread/pairs").status_code == 200

    logout_response = client.post("/api/auth/logout")
    assert logout_response.status_code == 200
    assert "max-age=0" in logout_response.headers["set-cookie"].lower()
    assert client.get("/api/spread/pairs").status_code == 401


def test_https_login_marks_cookie_secure(monkeypatch):
    _configure_auth(monkeypatch)
    client = TestClient(web_server.app)
    response = client.post(
        "/api/auth/login",
        json={"username": "admin", "password": "secret"},
        headers={"X-Forwarded-Proto": "https"},
    )

    assert "secure" in response.headers["set-cookie"].lower()


def test_public_path_sets_cookie_and_frontend_base(monkeypatch):
    _configure_auth(monkeypatch)
    monkeypatch.setenv("MONITOR_PUBLIC_PATH", "zhanhong")
    client = TestClient(web_server.app)

    login = client.post(
        "/api/auth/login",
        json={"username": "admin", "password": "secret"},
    )
    assert "path=/zhanhong" in login.headers["set-cookie"].lower()

    page = client.get("/")
    assert page.status_code == 200
    assert 'window.MONITOR_BASE = "/zhanhong";' in page.text


def test_websocket_uses_session_cookie(monkeypatch):
    _configure_auth(monkeypatch)
    client = TestClient(web_server.app)

    try:
        with client.websocket_connect("/ws/logs"):
            raise AssertionError("Unauthenticated WebSocket unexpectedly connected")
    except WebSocketDisconnect as exc:
        assert exc.code == 1008

    client.post(
        "/api/auth/login",
        json={"username": "admin", "password": "secret"},
    )
    with client.websocket_connect("/ws/logs") as websocket:
        assert websocket is not None
