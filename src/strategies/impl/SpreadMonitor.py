import os
import json
import math
import re
from typing import Dict, List, Any, Set

from src.strategies.base_strategy import BaseStrategy
from src.models import TickData


def _sanitize_name(name: str) -> str:
    """Sanitize a pair name for use in filenames and URL segments."""
    return re.sub(r"[^a-zA-Z0-9_-]", "_", name)


class SpreadMonitor(BaseStrategy):
    """Read-only strategy that monitors price spreads for multiple pairs.

    Each pair consists of 3 symbols: leg1, leg2, fx.
    Formula per pair: leg2_mid * fx_mid - leg1_mid

    Reads configuration from output/SpreadMonitor/config.json:
    {
      "pairs": [
        {
          "name": "AG-SI",
          "symbols": {
            "leg1": {"symbol": "ag2606", "gateway": "CTP", "label": "AG"},
            "leg2": {"symbol": "COMEX:F:SI:2607", "gateway": "TAP", "label": "SI"},
            "fx":   {"symbol": "CASH.USD.CNH.IDEALPRO", "gateway": "IB_PROXY", "label": "FX"}
          }
        }
      ],
      "interval_ms": 60000,
      "max_points": 1000,
      "stale_threshold_ms": 120000
    }

    Backward compatible: a single "symbols" block (no "pairs") is auto-wrapped
    into a single pair named "default".
    """

    CONFIG_PATH = os.path.join("output", "SpreadMonitor", "config.json")
    OUTPUT_DIR = os.path.join("output", "SpreadMonitor")

    def on_init(self) -> None:
        """Load config, initialize per-pair state, load existing history."""
        super().on_init()

        # 1. Load config — fail if missing
        config = self._load_config()

        # 2. Normalise to pairs list (backward compat)
        raw_pairs = self._normalise_pairs(config)
        if not raw_pairs:
            raise ValueError(
                "[SpreadMonitor] Config must contain at least one pair "
                "in the 'pairs' array (or a legacy 'symbols' block)."
            )

        # 3. Parse global params with defaults
        self.interval_ms = config.get("interval_ms", 60000)
        self.max_points = config.get("max_points", 1000)
        self.stale_threshold_ms = config.get("stale_threshold_ms", 120000)

        # 4. Build per-pair state
        self.pairs: Dict[str, dict] = {}
        self.all_symbols: Set[str] = set()

        for rp in raw_pairs:
            name = _sanitize_name(rp["name"])
            syms = rp["symbols"]

            leg1_sym = syms["leg1"]["symbol"]
            leg2_sym = syms["leg2"]["symbol"]
            fx_sym = syms["fx"]["symbol"]

            self.pairs[name] = {
                "name": name,
                "display_name": rp["name"],
                "symbol_leg1": leg1_sym,
                "symbol_leg2": leg2_sym,
                "symbol_fx": fx_sym,
                "label_leg1": syms["leg1"]["label"].lower(),
                "label_leg2": syms["leg2"]["label"].lower(),
                "label_fx": syms["fx"]["label"].lower(),
                "ratio": rp.get("ratio", 1.0),
                "history": [],
                "last_calc_time": 0,
            }
            self.all_symbols.update([leg1_sym, leg2_sym, fx_sym])

        # 5. Shared quote cache
        self._quotes: Dict[str, TickData] = {}

        # 6. Ensure output directory exists, load per-pair history
        os.makedirs(self.OUTPUT_DIR, exist_ok=True)
        for pair in self.pairs.values():
            pair["history"] = self._load_history(pair["name"])

        # 7. Log summary
        pair_names = [p["name"] for p in self.pairs.values()]
        self.logger.info(
            f"[SpreadMonitor] Initialized {len(self.pairs)} pair(s): {pair_names}, "
            f"interval_ms={self.interval_ms}, max_points={self.max_points}, "
            f"stale_threshold_ms={self.stale_threshold_ms}, "
            f"total_symbols={len(self.all_symbols)}"
        )

    def on_start(self) -> None:
        """Activate the strategy."""
        super().on_start()
        pair_names = [p["name"] for p in self.pairs.values()]
        self.logger.info(f"[SpreadMonitor] Started monitoring pairs: {pair_names}")
        self.logger.info(f"[SpreadMonitor] Waiting for ticks on {len(self.all_symbols)} symbols: {sorted(self.all_symbols)}")

    def on_stop(self) -> None:
        """Persist context on shutdown."""
        total = sum(len(p["history"]) for p in self.pairs.values())
        self.logger.info(f"[SpreadMonitor] Stopping, {total} total history points across {len(self.pairs)} pair(s)")
        super().on_stop()

    # ── Tick processing ───────────────────────────────────────────────

    def on_tick(self, tick: TickData) -> None:
        """Process incoming market data ticks.

        Caches quotes in a shared pool, then evaluates each pair independently.
        """
        self.logger.debug(f"int_time:{tick.int_time}  symbol:{tick.symbol}  bp1:{tick.bid_price_1} \
                                                    ap1:{tick.ask_price_1} ")
        # (1) Filter: only process symbols that belong to at least one pair
        if tick.symbol not in self.all_symbols:
            return

        # (2) Sanity checks on bid/ask
        if tick.ask_price_1 <= 0 or tick.bid_price_1 <= 0:
            return
        if tick.bid_price_1 >= tick.ask_price_1:
            return

        # (3) Cache the quote (shared across pairs)
        is_new_symbol = tick.symbol not in self._quotes
        self._quotes[tick.symbol] = tick

        # Log first arrival of each symbol
        if is_new_symbol:
            missing = self.all_symbols - set(self._quotes.keys())
            self.logger.info(
                f"[SpreadMonitor] First tick for '{tick.symbol}' "
                f"— still waiting for: {sorted(missing) if missing else 'none'}"
            )

        # (4) Evaluate each pair independently
        for pair in self.pairs.values():
            self._evaluate_pair(pair, tick)

    # ── Pair evaluation ────────────────────────────────────────────────

    def _evaluate_pair(self, pair: dict, tick: TickData) -> None:
        """Try to calculate spread for a single pair."""
        # Check all 3 symbols have quotes
        q_leg1 = self._quotes.get(pair["symbol_leg1"])
        q_leg2 = self._quotes.get(pair["symbol_leg2"])
        q_fx = self._quotes.get(pair["symbol_fx"])
        if not all([q_leg1, q_leg2, q_fx]):
            return

        now_ms = tick.local_time

        # Time gate
        if now_ms - pair["last_calc_time"] < self.interval_ms:
            return

        # Staleness check
        for label, q in [
            (pair["symbol_leg1"], q_leg1),
            (pair["symbol_leg2"], q_leg2),
            (pair["symbol_fx"], q_fx),
        ]:
            age = now_ms - q.local_time
            if age > self.stale_threshold_ms:
                self.logger.warning(
                    f"[SpreadMonitor:{pair['name']}] Stale quote for {label}: age={age}ms"
                )
                return

        # Mid prices
        leg1_mid = (q_leg1.bid_price_1 + q_leg1.ask_price_1) / 2.0
        leg2_mid = (q_leg2.bid_price_1 + q_leg2.ask_price_1) / 2.0
        fx_mid = (q_fx.bid_price_1 + q_fx.ask_price_1) / 2.0

        # Spread: leg2_mid * fx_mid - ratio * leg1_mid
        # Ratio converts leg1 to the same unit basis as leg2 (e.g. AG-SI: CNY/kg → CNY/oz)
        spread = leg2_mid * fx_mid - pair["ratio"] * leg1_mid

        if not math.isfinite(spread):
            self.logger.warning(
                f"[SpreadMonitor:{pair['name']}] Non-finite spread, skipping"
            )
            return

        # Build data point
        data_point = {
            "time": tick.update_time,
            "timestamp_ms": now_ms,
            f"{pair['label_leg1']}_price": round(leg1_mid, 2),
            f"{pair['label_leg2']}_price": round(leg2_mid, 4),
            f"{pair['label_fx']}_rate": round(fx_mid, 6),
            "spread": round(spread, 4),
        }

        # Append and trim
        pair["history"].append(data_point)
        if len(pair["history"]) > self.max_points:
            pair["history"] = pair["history"][-self.max_points :]

        # Persist
        self._save_history(pair["name"], pair["history"])

        # Update last calc time
        pair["last_calc_time"] = now_ms

        # Log
        self.logger.info(
            f"[SPREAD:{pair['name']}] "
            f"{pair['label_leg1']}={leg1_mid:.2f} "
            f"{pair['label_leg2']}={leg2_mid:.4f} "
            f"{pair['label_fx']}={fx_mid:.6f} "
            f"ratio={pair['ratio']:.7f} "
            f"spread={spread:.4f}"
        )

    # ── Config loading ─────────────────────────────────────────────────

    def _load_config(self) -> Dict[str, Any]:
        """Load and validate the strategy config file.

        Raises FileNotFoundError if config.json does not exist.
        """
        if not os.path.exists(self.CONFIG_PATH):
            raise FileNotFoundError(
                f"[SpreadMonitor] Config file not found at '{self.CONFIG_PATH}'. "
                f"Please create it with a 'pairs' array (or legacy 'symbols' block). "
                f"See output/SpreadMonitor/config.json for an example."
            )

        with open(self.CONFIG_PATH, "r", encoding="utf-8") as f:
            config = json.load(f)

        return config

    def _normalise_pairs(self, config: dict) -> List[dict]:
        """Normalise config into a list of pair dicts.

        Supports both the new 'pairs' array and the legacy 'symbols' block.
        """
        if "pairs" in config:
            pairs = config["pairs"]
            if not isinstance(pairs, list):
                raise ValueError(
                    "[SpreadMonitor] Config 'pairs' must be an array"
                )
            # Validate each pair
            for i, pair in enumerate(pairs):
                if "name" not in pair:
                    raise ValueError(
                        f"[SpreadMonitor] Pair at index {i} missing 'name'"
                    )
                if "symbols" not in pair:
                    raise ValueError(
                        f"[SpreadMonitor] Pair '{pair['name']}' missing 'symbols'"
                    )
                syms = pair["symbols"]
                for key in ("leg1", "leg2", "fx"):
                    if key not in syms:
                        raise ValueError(
                            f"[SpreadMonitor] Pair '{pair['name']}' missing 'symbols.{key}'"
                        )
                    entry = syms[key]
                    for field in ("symbol", "gateway", "label"):
                        if field not in entry:
                            raise ValueError(
                                f"[SpreadMonitor] Pair '{pair['name']}' "
                                f"missing 'symbols.{key}.{field}'"
                            )
            return pairs

        # Legacy format: single "symbols" block
        if "symbols" in config:
            syms = config["symbols"]
            for key in ("leg1", "leg2", "fx"):
                if key not in syms:
                    raise ValueError(
                        f"[SpreadMonitor] Legacy config missing 'symbols.{key}'"
                    )
                entry = syms[key]
                for field in ("symbol", "gateway", "label"):
                    if field not in entry:
                        raise ValueError(
                            f"[SpreadMonitor] Legacy config missing "
                            f"'symbols.{key}.{field}'"
                        )
            self.logger.info(
                "[SpreadMonitor] Using legacy single-pair config — "
                "consider migrating to 'pairs' array format."
            )
            return [{"name": "default", "symbols": syms}]

        raise ValueError(
            "[SpreadMonitor] Config must contain either 'pairs' (array) "
            "or 'symbols' (legacy single-pair block)."
        )

    # ── History file I/O ───────────────────────────────────────────────

    def _history_path(self, pair_name: str) -> str:
        """Return the history file path for a given pair."""
        return os.path.join(self.OUTPUT_DIR, f"spread_history_{pair_name}.json")

    def _load_history(self, pair_name: str) -> List[Dict[str, Any]]:
        """Load existing spread history for a pair from disk.

        Returns [] if the file does not exist (first run) or is corrupt.
        """
        path = self._history_path(pair_name)
        if not os.path.exists(path):
            return []
        try:
            with open(path, "r", encoding="utf-8") as f:
                data = json.load(f)
            if isinstance(data, list):
                self.logger.info(
                    f"[SpreadMonitor:{pair_name}] Loaded {len(data)} history points"
                )
                return data
            return []
        except (json.JSONDecodeError, IOError) as e:
            self.logger.warning(
                f"[SpreadMonitor:{pair_name}] Could not load history: {e}"
            )
            return []

    def _save_history(self, pair_name: str, history: List[Dict[str, Any]]) -> None:
        """Atomically write history for a pair to disk."""
        path = self._history_path(pair_name)
        tmp_path = path + ".tmp"
        try:
            with open(tmp_path, "w", encoding="utf-8") as f:
                json.dump(history, f, indent=2)
            os.replace(tmp_path, path)
        except IOError as e:
            self.logger.error(
                f"[SpreadMonitor:{pair_name}] Failed to write history: {e}"
            )
