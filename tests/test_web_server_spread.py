import json

from src.app import web_server


def test_discover_pairs_keeps_pair_title_and_exposes_symbols(tmp_path, monkeypatch):
    spread_dir = tmp_path / "SpreadMonitor"
    spread_dir.mkdir()
    config_path = spread_dir / "config.json"
    config_path.write_text(
        json.dumps({
            "pairs": [{
                "name": "AG-SI",
                "symbols": {
                    "leg1": {
                        "symbol": "ag2606",
                        "gateway": "CTP",
                        "label": "AG",
                    },
                    "leg2": {
                        "symbol": "FUT:SI:202607:COMEX:5000:SI",
                        "gateway": "IB_PROXY",
                        "label": "SI",
                    },
                    "fx": {
                        "symbol": "CASH.USD.CNH.IDEALPRO",
                        "gateway": "IB_PROXY",
                        "label": "FX",
                    },
                },
            }],
        }),
        encoding="utf-8",
    )
    (spread_dir / "spread_history_AG-SI.json").write_text("[]", encoding="utf-8")
    monkeypatch.setattr(web_server, "SPREAD_DIR", str(spread_dir))
    monkeypatch.setattr(web_server, "SPREAD_CONFIG_PATH", str(config_path))

    assert web_server._discover_pairs() == [{
        "id": "AG-SI",
        "name": "AG-SI",
        "symbols": {
            "leg1": "ag2606",
            "leg2": "FUT:SI:202607:COMEX:5000:SI",
            "fx": "CASH.USD.CNH.IDEALPRO",
        },
        "stat_labels": {
            "ag_price": "ag2606",
            "si_price": "FUT:SI:202607:COMEX:5000:SI",
            "fx_rate": "CASH.USD.CNH.IDEALPRO",
        },
    }]


def test_discover_pairs_falls_back_for_history_without_config(tmp_path, monkeypatch):
    spread_dir = tmp_path / "SpreadMonitor"
    spread_dir.mkdir()
    (spread_dir / "spread_history_AG_SI.json").write_text("[]", encoding="utf-8")
    monkeypatch.setattr(web_server, "SPREAD_DIR", str(spread_dir))
    monkeypatch.setattr(
        web_server,
        "SPREAD_CONFIG_PATH",
        str(spread_dir / "missing.json"),
    )

    assert web_server._discover_pairs() == [{
        "id": "AG_SI",
        "name": "AG SI",
        "symbols": {},
        "stat_labels": {},
    }]
