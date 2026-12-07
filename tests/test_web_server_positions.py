import json

from src.app import web_server


def test_read_position_latest_and_status(tmp_path, monkeypatch):
    position_dir = tmp_path / "PositionMonitor"
    position_dir.mkdir()
    latest_path = position_dir / "latest_success.json"
    status_path = position_dir / "status.json"
    latest_path.write_text(
        json.dumps({
            "time": "2026-06-28T14:30:00+08:00",
            "gateways": {"IB_PROXY": []},
        }),
        encoding="utf-8",
    )
    status_path.write_text(
        json.dumps({
            "last_attempt_complete": True,
            "last_success_time": "2026-06-28T14:30:00+08:00",
        }),
        encoding="utf-8",
    )
    monkeypatch.setattr(web_server, "POSITION_LATEST_SUCCESS_PATH", str(latest_path))
    monkeypatch.setattr(web_server, "POSITION_STATUS_PATH", str(status_path))

    assert web_server._read_position_json(
        web_server.POSITION_LATEST_SUCCESS_PATH,
        None,
    )["gateways"] == {"IB_PROXY": []}
    assert web_server._read_position_json(
        web_server.POSITION_STATUS_PATH,
        None,
    )["last_attempt_complete"] is True


def test_read_position_json_returns_default_for_missing_file(tmp_path):
    assert web_server._read_position_json(str(tmp_path / "missing.json"), None) is None
