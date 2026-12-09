import unittest
import time
import json
import configparser
import os
import tempfile
from types import SimpleNamespace
from unittest.mock import MagicMock
from src.engine import TradingEngine
from src.models import EngineEventType, TickData, Direction, Offset, PositionData
from src.strategies.base_strategy import BaseStrategy
from tests.route_config import same_gateway_routes

class MockStrategy(BaseStrategy):
    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self.init_called = False
        self.start_called = False
        self.tick_count = 0

    def on_init(self):
        self.init_called = True
        self.logger.info("MockStrategy on_init called")

    def on_start(self):
        self.active = True
        self.start_called = True
        self.logger.info("MockStrategy on_start called")

    def on_tick(self, tick: TickData):
        self.tick_count += 1
        self.logger.info(f"MockStrategy on_tick called: {self.tick_count}")

class TestEngineLifecycle(unittest.TestCase):
    def setUp(self):
        self.tmpdir = tempfile.TemporaryDirectory()
        self.old_cwd = os.getcwd()
        os.chdir(self.tmpdir.name)

        # 1. Setup a minimal engine
        self.engine = TradingEngine(strategies_dir="tests/mock_strategies")
        
        # 2. Mock a gateway
        self.gateway_name = "MOCK_GW"
        self.mock_gateway = MagicMock()
        self.engine.add_gateway(self.gateway_name, self.mock_gateway)
        
        # 3. Prepare config for a strategy
        self.config_ini = configparser.ConfigParser()
        self.config_ini.add_section("MockStrategy")
        self.config_ini.set(
            "MockStrategy",
            "symbols",
            json.dumps(same_gateway_routes({self.gateway_name: ["test_sym"]})),
        )

    def tearDown(self):
        if self.engine.active:
            self.engine.stop()
        os.chdir(self.old_cwd)
        self.tmpdir.cleanup()

    def write_positions(self):
        os.makedirs("output/MockStrategy", exist_ok=True)
        with open("output/MockStrategy/positions.json", "w", encoding="utf-8") as f:
            json.dump(
                {
                    "test_sym": {
                        "long": {"volume": 0, "yesterday_volume": 0},
                        "short": {"volume": 0, "yesterday_volume": 0},
                    }
                },
                f,
            )

    def test_full_startup_sequence(self):
        """
        Verify the sequence:
        Engine Start -> Gateway Sync -> Strategy on_init -> Strategy on_start -> Tick Flow
        """
        # Inject MockStrategy directly into strategy manager for simplicity in testing
        strategy = MockStrategy(
            self.engine,
            "MockStrategy",
            {"symbols": json.dumps(same_gateway_routes({self.gateway_name: ["test_sym"]}))},
        )
        self.engine.strategy_manager.strategies["MockStrategy"] = strategy
        self.write_positions()
        
        # Start Engine
        self.engine.start(self.config_ini)
        time.sleep(0.5)
        
        # 1. Initially, all_synced should be False, and on_init/on_start not called
        self.assertFalse(self.engine.all_synced)
        self.assertFalse(strategy.init_called)
        self.assertFalse(strategy.start_called)
        
        # 2. Send a Tick while NOT synced - should be ignored
        tick = TickData(
            "test_sym",
            "EX",
            100.0,
            10,
            0,
            0,
            0,
            "12:00:00",
            0,
            120000000,
            int(time.time() * 1000),
            gateway_name=self.gateway_name,
        )
        self.engine.put_tick(tick)
        time.sleep(0.5)
        self.assertEqual(strategy.tick_count, 0, "Tick should have been blocked before sync")
        
        # 3. Signal account sync done. Startup no longer waits for query_position.
        self.engine.put_account_sync_done(self.gateway_name)
        time.sleep(0.5)
        
        # 4. Verify strategies are activated
        self.assertTrue(self.engine.all_synced)
        self.assertTrue(strategy.is_on_position)
        self.assertTrue(strategy.init_called, "on_init should be called after sync")
        self.assertTrue(strategy.start_called, "on_start should be called after sync")
        self.mock_gateway.query_position.assert_not_called()
        
        # 5. Send another Tick - should now be processed
        self.engine.put_tick(tick)
        time.sleep(1.0) # Give more time for the event loop
        self.assertEqual(strategy.tick_count, 1, f"Tick should be processed after sync (count={strategy.tick_count})")
        
        # Stop Engine
        self.engine.stop()

    def test_startup_account_sync_skips_md_only_gateway(self):
        self.engine.gateways.clear()
        md_only_gateway = MagicMock()
        md_only_gateway.td_enabled = False
        trading_gateway = MagicMock()
        trading_gateway.td_enabled = True
        self.engine.add_gateway("CTP", md_only_gateway)
        self.engine.add_gateway("RH_CN", trading_gateway)
        self.engine.strategy_manager.load_strategies = MagicMock()
        self.engine.strategy_manager.strategies.clear()

        self.engine.start()

        md_only_gateway.query_account.assert_not_called()
        trading_gateway.query_account.assert_called_once_with()

    def test_td_route_rejects_gateway_with_td_disabled(self):
        self.engine.gateways.clear()
        gateway = MagicMock()
        gateway.td_enabled = False
        self.engine.add_gateway("CTP", gateway)
        strategy = MagicMock()
        strategy.strategy_name = "MdOnlyMismatch"
        strategy.gateways.return_value = ["CTP"]
        strategy.symbols.return_value = ["ag2612"]
        self.engine.strategy_manager.strategies = {
            strategy.strategy_name: strategy
        }

        with self.assertRaisesRegex(
            RuntimeError,
            "strategy=MdOnlyMismatch gateway=CTP.*td_enabled=false",
        ):
            self.engine._validate_strategy_gateway_capabilities()

        self.assertTrue(self.engine.startup_failed)

    def test_md_route_rejects_gateway_with_md_disabled(self):
        self.engine.gateways.clear()
        gateway = MagicMock()
        gateway.md_enabled = False
        self.engine.add_gateway("CTP", gateway)
        strategy = MagicMock()
        strategy.strategy_name = "DisabledMdMismatch"
        strategy.md_gateways.return_value = ["CTP"]
        strategy.instrument_routes = {
            "ag2612": SimpleNamespace(
                md=SimpleNamespace(gateway="CTP")
            )
        }
        self.engine.strategy_manager.strategies = {
            strategy.strategy_name: strategy
        }

        with self.assertRaisesRegex(
            RuntimeError,
            "strategy=DisabledMdMismatch gateway=CTP.*md_enabled=false",
        ):
            self.engine._validate_strategy_gateway_capabilities()

        self.assertTrue(self.engine.startup_failed)

    def test_missing_positions_file_generates_template_and_aborts_startup(self):
        strategy = MockStrategy(
            self.engine,
            "MockStrategy",
            {"symbols": json.dumps(same_gateway_routes({self.gateway_name: ["test_sym"]}))},
        )
        self.engine.strategy_manager.strategies["MockStrategy"] = strategy

        self.engine.start(self.config_ini)
        time.sleep(0.5)
        self.engine.put_account_sync_done(self.gateway_name)
        time.sleep(0.5)

        self.assertFalse(self.engine.active)
        self.assertFalse(self.engine.all_synced)
        self.assertFalse(strategy.init_called)
        self.assertFalse(strategy.start_called)
        self.mock_gateway.query_position.assert_not_called()

        with open("output/MockStrategy/positions.json", "r", encoding="utf-8") as f:
            data = json.load(f)

        trading_day = data.pop("trading_day")
        self.assertRegex(trading_day, r"^\d{8}$")
        self.assertEqual(
            data,
            {
                "test_sym": {
                    "long": {"volume": 0, "yesterday_volume": 0},
                    "short": {"volume": 0, "yesterday_volume": 0},
                }
            },
        )

    def test_event_queue_uses_engine_event_enum(self):
        tick = TickData(
            "test_sym",
            "EX",
            100.0,
            10,
            0,
            0,
            0,
            "12:00:00",
            0,
            120000000,
            gateway_name=self.gateway_name,
        )

        self.engine.put_tick(tick)

        event_type, queued_tick = self.engine.event_queue.get_nowait()
        self.assertIs(event_type, EngineEventType.TICK)
        self.assertIs(queued_tick, tick)

    def test_send_order_rejects_price_not_multiple_of_tick_size(self):
        self.engine.register_symbol_tick_size("test_sym", 10)

        result = self.engine.send_order(
            "test_sym",
            price=100.5,
            volume=1,
            direction=Direction.BUY,
            offset=Offset.OPEN,
            gateway_name=self.gateway_name,
        )

        self.assertEqual(result, "")
        self.mock_gateway.send_order.assert_not_called()

    def test_send_order_accepts_price_multiple_of_tick_size(self):
        self.engine.register_symbol_tick_size("test_sym", 0.1)
        self.mock_gateway.send_order.return_value = "order-1"
        self.mock_gateway.is_connected.return_value = True

        result = self.engine.send_order(
            "test_sym",
            price=100.3,
            volume=1,
            direction=Direction.BUY,
            offset=Offset.OPEN,
            gateway_name=self.gateway_name,
        )

        self.assertEqual(result, "order-1")
        self.mock_gateway.send_order.assert_called_once_with(
            "test_sym",
            100.3,
            1,
            Direction.BUY,
            Offset.OPEN,
            strategy_id="",
        )

    def test_send_order_rejects_disconnected_gateway(self):
        self.mock_gateway.is_connected.return_value = False

        result = self.engine.send_order(
            "test_sym",
            price=100,
            volume=1,
            direction=Direction.BUY,
            offset=Offset.OPEN,
            gateway_name=self.gateway_name,
        )

        self.assertEqual(result, "")
        self.mock_gateway.send_order.assert_not_called()

    def test_fail_gateway_sets_fatal_exit_code(self):
        self.engine.active = True

        self.engine.fail_gateway(self.gateway_name, "reconnect exhausted")

        self.assertFalse(self.engine.active)
        self.assertEqual(self.engine.exit_code, -1)
        self.assertIn("reconnect exhausted", self.engine.fatal_error)

    def test_trader_session_halt_is_terminal(self):
        class Strategy:
            def __init__(self):
                self.active = True
                self.stopped = 0

            def on_stop(self):
                self.stopped += 1
                self.active = False

            def save_positions(self):
                return None

        strategy = Strategy()
        self.engine.strategy_manager.strategies["arb"] = strategy
        self.engine.active = True
        self.mock_gateway.connected = True
        self.mock_gateway.is_connected.return_value = True
        self.mock_gateway.send_order.return_value = "order-1"
        order = MagicMock()
        order.order_id = "order-1"

        self.engine.halt_trader_session(
            "CTP",
            "TD_DISCONNECTED reason=8193 message=heartbeat timeout",
        )

        self.assertTrue(self.engine.halted)
        self.assertFalse(self.engine.active)
        self.assertEqual(self.engine.exit_code, -1)
        self.assertIn("8193", self.engine.fatal_error)
        self.assertIn("restart the process manually", self.engine.fatal_error)
        self.assertEqual(strategy.stopped, 1)
        self.assertFalse(strategy.active)
        self.assertTrue(self.mock_gateway._trader_session_halted)
        self.assertFalse(self.mock_gateway.connected)
        self.mock_gateway.stop_event.set.assert_called()

        result = self.engine.send_order(
            "test_sym",
            price=100,
            volume=1,
            direction=Direction.BUY,
            offset=Offset.OPEN,
            gateway_name=self.gateway_name,
        )
        self.assertEqual(result, "")
        self.mock_gateway.send_order.assert_not_called()
        self.engine.cancel_order(order, gateway_name=self.gateway_name)
        self.mock_gateway.cancel_order.assert_not_called()

        self.engine.halt_trader_session("CTP", "TD_READY")
        self.assertEqual(strategy.stopped, 1)
        self.assertTrue(self.engine.halted)
        self.assertIn(
            "TD_DISCONNECTED reason=8193 message=heartbeat timeout",
            self.engine.fatal_error,
        )

if __name__ == "__main__":
    unittest.main()
