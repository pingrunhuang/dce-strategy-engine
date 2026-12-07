import unittest
import os
import shutil
import json
from datetime import datetime
import pandas as pd
from unittest.mock import MagicMock, patch
from src.strategies.base_strategy import BaseStrategy
from src.models import Direction, Offset, TickData
from tests.route_config import same_gateway_routes

class DummyStrategy(BaseStrategy):
    def on_tick(self, tick: TickData) -> None:
        pass

class TestStrategyConfig(unittest.TestCase):
    def setUp(self):
        self.engine = MagicMock()
        self.strategy = DummyStrategy(self.engine, name="TestStrategy")
        self.output_dir = os.path.join("output", "TestStrategy")

    def tearDown(self):
        # Clean up only this test strategy's output.
        if os.path.exists(self.output_dir):
            shutil.rmtree(self.output_dir)

    def test_save_load_json(self):
        # Test pd.Series to JSON
        config_ser = pd.Series({"a": 1, "b": "test"}, name="my_config")
        filename = "test_config.json"
        
        self.strategy.save_config(config_ser, filename)
        
        # Verify file exists
        file_path = os.path.join(self.output_dir, filename)
        self.assertTrue(os.path.exists(file_path))
        
        # Load and verify
        loaded_series = self.strategy.load_config(filename)
        self.assertIsInstance(loaded_series, pd.Series)
        self.assertEqual(loaded_series["a"], 1)
        self.assertEqual(loaded_series["b"], "test")

    def test_enforce_json_extension(self):
        # Even if we pass .csv, it should save as .json
        config_ser = pd.Series({"x": 100}, name="forced_json")
        requested_filename = "data.csv"
        expected_filename = "data.json"
        
        self.strategy.save_config(config_ser, requested_filename)
        
        # Verify .json file exists, but .csv does not
        json_path = os.path.join(self.output_dir, expected_filename)
        csv_path = os.path.join(self.output_dir, requested_filename)
        
        self.assertTrue(os.path.exists(json_path))
        self.assertFalse(os.path.exists(csv_path))
        
        # Loading with .csv should also find the .json file
        loaded_series = self.strategy.load_config(requested_filename)
        self.assertEqual(loaded_series["x"], 100)

    def test_invalid_type_save(self):
        # Test passing dict instead of Series
        config_dict = {"a": 1}
        filename = "invalid.json"
        # This should log an error and NOT create a file
        self.strategy.save_config(config_dict, filename)
        file_path = os.path.join(self.output_dir, filename)
        self.assertFalse(os.path.exists(file_path))

    def test_load_non_existent(self):
        # Should return an empty Series
        result = self.strategy.load_config("missing.json")
        self.assertIsInstance(result, pd.Series)
        self.assertTrue(result.empty)

    def test_start_sets_today_trading_date(self):
        with patch("src.strategies.base_strategy.datetime") as mock_datetime:
            mock_datetime.now.return_value = datetime(2026, 6, 10)
            self.assertEqual(self.strategy.get_today_date(), 20260610)
            self.strategy.on_start()

        self.assertEqual(self.strategy.context.trading_date, 20260610)
        self.assertTrue(self.strategy.active)

    def test_symbols_json_defines_gateway_relationships(self):
        strategy = DummyStrategy(
            self.engine,
            name="MappedStrategy",
            settings={
                "symbols": json.dumps(same_gateway_routes({
                    "ctp": ["au2608"],
                    "IB_PROXY": ["CASH.USD.CNH.IDEALPRO"],
                }))
            },
        )

        self.assertEqual(strategy.get_gateway("au2608"), "CTP")
        self.assertEqual(
            strategy.get_gateway("CASH.USD.CNH.IDEALPRO"),
            "IB_PROXY",
        )
        self.assertEqual(strategy.gateways(), ["CTP", "IB_PROXY"])
        self.assertEqual(strategy.symbols("CTP"), ["au2608"])

    def test_symbols_json_accepts_tick_size_entries(self):
        strategy = DummyStrategy(
            self.engine,
            name="MappedStrategy",
            settings={
                "symbols": json.dumps(same_gateway_routes({
                    "IB_PROXY": [
                        ["FUT:GC:202608:COMEX:100:GC", 10],
                        "CASH.USD.CNH.IDEALPRO",
                    ],
                }))
            },
        )

        self.assertEqual(
            strategy.symbols("IB_PROXY"),
            ["FUT:GC:202608:COMEX:100:GC", "CASH.USD.CNH.IDEALPRO"],
        )
        self.assertEqual(
            strategy.get_gateway("FUT:GC:202608:COMEX:100:GC"),
            "IB_PROXY",
        )
        self.assertEqual(
            strategy.get_tick_size("FUT:GC:202608:COMEX:100:GC"),
            10,
        )
        self.assertIsNone(strategy.get_tick_size("CASH.USD.CNH.IDEALPRO"))

    def test_send_order_routes_using_symbol_gateway_mapping(self):
        strategy = DummyStrategy(
            self.engine,
            name="MappedStrategy",
            settings={"symbols": json.dumps(same_gateway_routes({"IB_PROXY": ["AAPL"]}))},
        )

        strategy.send_order(
            "AAPL",
            Direction.BUY,
            price=100,
            volume=1,
        )

        self.engine.send_order.assert_called_once()
        self.assertEqual(self.engine.send_order.call_args.args[-1], "IB_PROXY")
        self.assertEqual(
            self.engine.send_order.call_args.kwargs["strategy_id"],
            "MappedStrategy",
        )
        self.assertEqual(self.engine.send_order.call_args.args[3], Direction.BUY)
        self.assertEqual(self.engine.send_order.call_args.args[4], Offset.NONE)

    def test_send_order_requires_direction_and_offset_enums(self):
        strategy = DummyStrategy(
            self.engine,
            name="MappedStrategy",
            settings={"symbols": json.dumps(same_gateway_routes({"IB_PROXY": ["AAPL"]}))},
        )

        with self.assertRaises(TypeError):
            strategy.send_order("AAPL")
        with self.assertRaises(TypeError):
            strategy.send_order("AAPL", direction="BUY")
        with self.assertRaises(TypeError):
            strategy.send_order(
                "AAPL",
                Direction.BUY,
                offset="OPEN",
            )

    def test_send_order_rejects_unconfigured_symbol(self):
        result = self.strategy.send_order(
            "UNKNOWN",
            Direction.BUY,
            price=100,
            volume=1,
        )

        self.assertEqual(result, "")
        self.engine.send_order.assert_not_called()

if __name__ == "__main__":
    unittest.main()
