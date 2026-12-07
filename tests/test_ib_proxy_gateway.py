import logging
import os
import unittest
import json
import time
import zmq
import threading
import tempfile
import pytest
from dotenv import load_dotenv
from unittest.mock import MagicMock
from src.engine import TradingEngine
from src.gateways.ib_proxy import IbProxyGateway
from src.constants import IbProxyTopic
from src.models import (
    TickData, AccountData, PositionData, TradeData, OrderData,
    Direction, Offset, Status, OrderStatus, OrderQueryStatus
)

load_dotenv()


def _truthy(value: str) -> bool:
    return value.lower() in {"1", "true", "yes", "on"}


class EngineStub:
    logger = logging.getLogger("test_ib_proxy_external")


def test_process_tick_logs_and_skips_non_finite_market_values(tmp_path):
    engine = MagicMock()
    gateway = IbProxyGateway(engine, {
        "IB_PROXY_CONTRACT_REGISTRY_PATH": str(tmp_path / "registry.json"),
    })
    gateway.contract_registry.update_contracts([{
        "request_symbol": "STK.AAPL.USD.SMART",
        "symbol_key": "STK.AAPL.USD.SMART",
        "topic": "marketdata.IB.265598",
        "conId": 265598,
        "symbol": "AAPL",
        "currency": "USD",
        "secType": "STK",
        "exchange": "SMART",
    }])
    tick_payload = {
        "conId": 265598,
        "symbol": "AAPL",
        "last": float("nan"),
        "volume": float("nan"),
        "bid": float("nan"),
        "bidSize": float("nan"),
        "ask": float("inf"),
        "askSize": float("-inf"),
        "time": "2026-05-29T10:00:00+00:00",
        "exchange": "SMART",
    }

    gateway._process_tick(
        "marketdata.IB.265598",
        tick_payload,
    )

    engine.put_tick.assert_not_called()
    engine.logger.error.assert_called_once()
    log_message = engine.logger.error.call_args.args[0]
    assert "Skipping tick with non-finite values" in log_message
    assert "payload=" in log_message
    assert "volume" in log_message


def test_client_capability_config_is_applied(tmp_path):
    gateway = IbProxyGateway(
        MagicMock(),
        {
            "EnableMD": True,
            "EnableTD": False,
            "IB_PROXY_CONTRACT_REGISTRY_PATH": str(tmp_path / "registry.json"),
        },
    )

    assert gateway.client_md_enabled is True
    assert gateway.client_td_enabled is False
    assert gateway.md_enabled is True
    assert gateway.td_enabled is False
    assert gateway._enabled_topics() == [
        IbProxyTopic.STATUS,
        IbProxyTopic.MARKET_DATA,
    ]


def test_ping_records_capabilities_and_td_guard_is_local(tmp_path):
    engine = MagicMock()
    gateway = IbProxyGateway(
        engine,
        {"IB_PROXY_CONTRACT_REGISTRY_PATH": str(tmp_path / "registry.json")},
    )
    gateway._send_command = MagicMock(
        return_value={
            "status": "success",
            "database_ready": True,
            "md_enabled": True,
            "td_enabled": False,
        }
    )

    assert gateway.ping() is True
    assert gateway.md_enabled is True
    assert gateway.td_enabled is False
    gateway._send_command.reset_mock()
    assert gateway.send_order("AAPL", 100, 1, Direction.BUY, Offset.OPEN, "s") == ""
    gateway._send_command.assert_not_called()
    assert "td_enabled=false" in engine.logger.error.call_args.args[0]


def test_process_execution_maps_stable_identity_metadata(tmp_path):
    engine = MagicMock()
    gateway = IbProxyGateway(
        engine,
        {"IB_PROXY_CONTRACT_REGISTRY_PATH": str(tmp_path / "registry.json")},
    )
    gateway._process_execution(
        {
            "account": "DU12345",
            "symbol": "BTC",
            "event_id": "ib:event-1",
            "account_id": "DU12345",
            "client_id": "engine-01",
            "strategy_id": "crypto",
            "trading_day": "20260814",
            "execution": {
                "execId": "0001.01",
                "orderId": 123,
                "side": "BOT",
                "price": 60000.0,
                "shares": 1,
                "time": "2026-08-14T10:05:00",
                "exchange": "PAXOS",
            },
        }
    )

    trade = engine.put_trade.call_args.args[0]
    assert trade.event_id == "ib:event-1"
    assert trade.account_id == "DU12345"
    assert trade.client_id == "engine-01"
    assert trade.strategy_id == "crypto"
    assert trade.trading_day == "20260814"


class TestIbProxyGateway(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.context = zmq.Context()
        cls.pub_socket = cls.context.socket(zmq.PUB)
        cls.zmq_port = cls.pub_socket.bind_to_random_port("tcp://127.0.0.1")
        cls.rep_socket = cls.context.socket(zmq.REP)
        cls.zmq_rep_port = cls.rep_socket.bind_to_random_port("tcp://127.0.0.1")
        
    @classmethod
    def tearDownClass(cls):
        cls.pub_socket.close()
        cls.rep_socket.close()
        cls.context.term()

    def setUp(self):
        self.engine = MagicMock()
        self.registry_tmpdir = tempfile.TemporaryDirectory()
        self.config = {
            "ZMQ_HOST": "127.0.0.1",
            "ZMQ_PORT": self.zmq_port,
            "ZMQ_REP_PORT": self.zmq_rep_port,
            "IB_PROXY_CONTRACT_REGISTRY_PATH": os.path.join(
                self.registry_tmpdir.name,
                "ib_proxy_contract_registry.json",
            ),
            "IB_PROXY_PING_ON_CONNECT": False,
        }
        self.gateway = IbProxyGateway(self.engine, self.config)

    def tearDown(self):
        self.gateway.close()
        self.registry_tmpdir.cleanup()

    def reply_once(self, response):
        request_holder = {}

        def _reply():
            request_holder["request"] = self.rep_socket.recv_json()
            self.rep_socket.send_json(response)

        thread = threading.Thread(target=_reply)
        thread.start()
        return thread, request_holder

    def future_contract_metadata(self, expiry="202608", con_id=760200615):
        return {
            "request_symbol": f"FUT:SI:{expiry}:COMEX:5000:SI",
            "symbol_key": f"FUT.SI.USD.COMEX.{expiry}.5000.SI",
            "topic": f"marketdata.IB.{con_id}",
            "conId": con_id,
            "symbol": "SI",
            "currency": "USD",
            "secType": "FUT",
            "exchange": "COMEX",
            "localSymbol": "SIQ6",
            "lastTradeDateOrContractMonth": f"{expiry}27",
            "multiplier": "5000",
            "tradingClass": "SI",
        }

    def gold_contract_metadata(self):
        return {
            "request_symbol": "FUT:GC:202702:COMEX:100:GC",
            "symbol_key": "FUT.GC.USD.COMEX.202702.100.GC",
            "topic": "marketdata.IB.765079322",
            "conId": 765079322,
            "symbol": "GC",
            "currency": "USD",
            "secType": "FUT",
            "exchange": "COMEX",
            "localSymbol": "GCG7",
            "lastTradeDateOrContractMonth": "20270224",
            "multiplier": "100",
            "tradingClass": "GC",
        }

    def test_connect(self):
        success = self.gateway.connect()
        self.assertTrue(success)
        self.assertTrue(self.gateway.active)

    def test_connect_can_require_ping(self):
        config = dict(self.config)
        config["IB_PROXY_PING_ON_CONNECT"] = True
        gateway = IbProxyGateway(self.engine, config)
        thread, request_holder = self.reply_once({
            "status": "success",
            "message": "pong",
            "database_ready": True,
        })
        try:
            success = gateway.connect()
            thread.join(timeout=2)
        finally:
            gateway.close()

        self.assertTrue(success)
        self.assertEqual(request_holder["request"]["action"], "ping")

    def test_connect_subscribes_configured_symbols(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            registry_path = os.path.join(tmpdir, "ib_proxy_contract_registry.json")
            response = {
                "status": "success",
                "data": [
                    {
                        "request_symbol": "CASH.USD.CNH.IDEALPRO",
                        "symbol_key": "CASH.USD.CNH.IDEALPRO",
                        "topic": "marketdata.IB.123",
                        "symbol": "USD",
                        "currency": "CNH",
                        "secType": "CASH",
                        "exchange": "IDEALPRO",
                        "conId": 123,
                    }
                ],
            }
            thread, request_holder = self.reply_once(response)
            gateway = IbProxyGateway(self.engine, {
                "ZMQ_HOST": "127.0.0.1",
                "ZMQ_PORT": self.zmq_port,
                "ZMQ_REP_PORT": self.zmq_rep_port,
                "IB_PROXY_CONTRACT_REGISTRY_PATH": registry_path,
                "Symbols": ["CASH.USD.CNH.IDEALPRO"],
                "IB_PROXY_PING_ON_CONNECT": False,
            })

            try:
                success = gateway.connect()
                thread.join(timeout=2)
            finally:
                gateway.close()

            with open(registry_path, encoding="utf-8") as registry_file:
                registry = json.load(registry_file)

        self.assertTrue(success)
        self.assertEqual(request_holder["request"]["action"], "subscribe_market_data")
        self.assertEqual(request_holder["request"]["symbols"], ["CASH.USD.CNH.IDEALPRO"])
        self.assertEqual(
            registry["contracts"]["CASH.USD.CNH.IDEALPRO"]["topic"],
            "marketdata.IB.123",
        )

    def test_process_tick(self):
        self.gateway.connect()
        self.gateway.contract_registry.update_contracts(
            [{
                "request_symbol": "STK.AAPL.USD.SMART",
                "symbol_key": "STK.AAPL.USD.SMART",
                "topic": "marketdata.IB.265598",
                "conId": 265598,
                "symbol": "AAPL",
                "currency": "USD",
                "secType": "STK",
                "exchange": "SMART",
            }],
        )
        
        # Using a UTC timestamp
        tick_payload = {
            'conId': 265598,
            'symbol': 'AAPL',
            'last': 150.5,
            'volume': 1000,
            'bid': 150.4,
            'bidSize': 10,
            'ask': 150.6,
            'askSize': 20,
            'time': '2026-05-29T10:00:00+00:00',
            'exchange': 'SMART'
        }
        
        # Give ZMQ some time to connect
        time.sleep(0.5)
        
        topic = "marketdata.IB.265598"
        self.pub_socket.send_string(f"{topic} {json.dumps(tick_payload)}")
        
        # Wait for processing
        time.sleep(0.5)
        
        self.engine.put_tick.assert_called()
        tick = self.engine.put_tick.call_args[0][0]
        self.assertIsInstance(tick, TickData)
        self.assertEqual(tick.symbol, 'STK.AAPL.USD.SMART')
        self.assertEqual(tick.last_price, 150.5)
        self.assertEqual(tick.gateway_name, "IB_PROXY")
        
        # Verify timestamps
        # 1. update_millisec should be absolute epoch ms (10:00:00 UTC)
        # 10:00:00 UTC = 1780048800000
        self.assertEqual(tick.update_millisec, 1780048800000)
        
        # 2. int_time should be UTC+8 (10:00:00 UTC -> 18:00:00 UTC+8)
        # Expected: 180000000
        self.assertEqual(tick.int_time, 180000000)
        
        self.assertTrue(tick.local_time > 0)

    def test_process_tick_maps_conid_topic_through_registry(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            registry_path = os.path.join(tmpdir, "ib_proxy_contract_registry.json")
            gateway = IbProxyGateway(self.engine, {
                "ZMQ_HOST": "127.0.0.1",
                "ZMQ_PORT": self.zmq_port,
                "ZMQ_REP_PORT": self.zmq_rep_port,
                "IB_PROXY_CONTRACT_REGISTRY_PATH": registry_path,
                "IB_PROXY_PING_ON_CONNECT": False,
            })
            gateway.contract_registry.update_contracts(
                [self.future_contract_metadata()],
                requested_symbols=["FUT:SI:202608:COMEX:5000:SI"],
            )

            tick_payload = {
                "conId": 760200615,
                "symbol": "SI",
                "last": 38.25,
                "volume": 100,
                "bid": 38.2,
                "bidSize": 3,
                "ask": 38.3,
                "askSize": 4,
                "time": "2026-05-29T10:00:00+00:00",
                "exchange": "COMEX",
            }

            gateway._process_tick("marketdata.IB.760200615", tick_payload)
            gateway.close()

        self.engine.put_tick.assert_called()
        tick = self.engine.put_tick.call_args[0][0]
        self.assertEqual(tick.symbol, "FUT:SI:202608:COMEX:5000:SI")
        self.assertEqual(tick.exchange, "COMEX")
        self.assertEqual(tick.last_price, 38.25)

    def test_process_tick_ignores_unregistered_comex_conids(self):
        self.gateway.contract_registry.update_contracts(
            [self.gold_contract_metadata()],
        )
        unregistered_ticks = [
            (
                "marketdata.IB.766277073",
                {
                    "conId": 766277073,
                    "symbol": "SIL",
                    "symbol_key": "COMEX",
                    "exchange": "COMEX",
                    "bid": 44.49,
                    "ask": 44.51,
                },
            ),
            (
                "marketdata.IB.777000001",
                {
                    "conId": 777000001,
                    "symbol": "GC",
                    "symbol_key": "COMEX",
                    "exchange": "COMEX",
                    "bid": 3703.0,
                    "ask": 3704.0,
                },
            ),
        ]

        for topic, payload in unregistered_ticks:
            self.gateway._process_tick(topic, payload)

        self.engine.put_tick.assert_not_called()
        self.assertIsNone(
            self.gateway.contract_registry.lookup_by_con_id(766277073)
        )
        self.assertEqual(
            self.gateway.contract_registry.lookup_by_con_id(765079322)[
                "request_symbol"
            ],
            "FUT:GC:202702:COMEX:100:GC",
        )

    def test_process_tick_ignores_conflicting_topic_and_payload_conids(self):
        self.gateway.contract_registry.update_contracts(
            [self.gold_contract_metadata()],
        )

        self.gateway._process_tick(
            "marketdata.IB.765079322",
            {
                "conId": 766277073,
                "symbol": "SIL",
                "symbol_key": "COMEX",
                "exchange": "COMEX",
                "bid": 44.49,
                "ask": 44.51,
            },
        )

        self.engine.put_tick.assert_not_called()

    def test_process_account(self):
        self.gateway.connect()
        
        account_payload = {
            'account': 'DU12345',
            'tag': 'NetLiquidation',
            'value': '100000.0',
            'currency': 'USD'
        }
        
        time.sleep(0.5)
        self.pub_socket.send_string(f"account.DU12345 {json.dumps(account_payload)}")
        time.sleep(0.5)
        
        self.engine.put_account.assert_called()
        account = self.engine.put_account.call_args[0][0]
        self.assertIsInstance(account, AccountData)
        self.assertEqual(account.account_id, 'DU12345')
        self.assertEqual(account.balance, 100000.0)

    def test_process_position(self):
        self.gateway.connect()
        
        pos_payload = {
            'account': 'DU12345',
            'symbol': 'TSLA',
            'position': 10,
            'avgCost': 200.0
        }
        
        time.sleep(0.5)
        self.pub_socket.send_string(f"portfolio.DU12345 {json.dumps(pos_payload)}")
        time.sleep(0.5)
        
        self.engine.put_position.assert_called()
        pos = self.engine.put_position.call_args[0][0]
        self.assertIsInstance(pos, PositionData)
        self.assertEqual(pos.symbol, 'TSLA')
        self.assertEqual(pos.volume, 10)
        self.assertEqual(pos.direction, Direction.BUY)

    def test_process_execution(self):
        self.gateway.connect()
        
        exec_payload = {
            'account': 'DU12345',
            'symbol': 'BTC',
            'execution': {
                'execId': '0001.01',
                'orderId': 123,
                'side': 'BOT',
                'price': 60000.0,
                'shares': 1,
                'time': '2026-05-29T10:05:00',
                'exchange': 'PAXOS'
            }
        }
        
        time.sleep(0.5)
        self.pub_socket.send_string(f"executions.DU12345 {json.dumps(exec_payload)}")
        time.sleep(0.5)
        
        self.engine.put_trade.assert_called()
        trade = self.engine.put_trade.call_args[0][0]
        self.assertIsInstance(trade, TradeData)
        self.assertEqual(trade.symbol, 'BTC')
        self.assertEqual(trade.trade_id, '0001.01')
        self.assertEqual(trade.order_id, '123')
        self.assertEqual(trade.direction, Direction.BUY)
        self.assertEqual(trade.price, 60000.0)

    def test_process_order(self):
        self.gateway.connect()

        order_payload = {
            "account": "DU12345",
            "symbol": "AAPL",
            "currency": "USD",
            "secType": "STK",
            "exchange": "SMART",
            "order_id": 321,
            "orderRef": "strategy-ref",
            "client_order_id": "strategy-ref",
            "broker_order_id": "321",
            "client_id": "engine-01",
            "strategy_id": "StockStrategy",
            "action": "BUY",
            "orderType": "LMT",
            "lmtPrice": 150.0,
            "totalQuantity": 10,
            "filled": 4,
            "remaining": 6,
            "status": "Submitted",
        }

        time.sleep(0.5)
        self.pub_socket.send_string(f"orders.DU12345 {json.dumps(order_payload)}")
        time.sleep(0.5)

        self.engine.put_order.assert_called()
        order = self.engine.put_order.call_args[0][0]
        self.assertIsInstance(order, OrderData)
        self.assertEqual(order.symbol, "STK.AAPL.USD.SMART")
        self.assertEqual(order.order_id, "strategy-ref")
        self.assertEqual(order.client_order_id, "strategy-ref")
        self.assertEqual(order.broker_order_id, "321")
        self.assertEqual(order.direction, Direction.BUY)
        self.assertEqual(order.price, 150.0)
        self.assertEqual(order.volume, 10)
        self.assertEqual(order.traded, 4)
        self.assertEqual(order.status.value, Status.PARTTRADED)
        self.assertEqual(order.order_ref, "strategy-ref")
        self.assertEqual(order.client_id, "engine-01")
        self.assertEqual(order.strategy_id, "StockStrategy")

    def test_send_order_places_limit_order(self):
        self.gateway.connect()
        thread, request_holder = self.reply_once({"status": "success", "order_id": 321})

        order_id = self.gateway.send_order(
            "CASH.USD.CNH.IDEALPRO",
            7.1,
            25000,
            Direction.BUY,
            Offset.OPEN,
            strategy_id="FxStrategy",
        )
        thread.join(timeout=2)

        request = request_holder["request"]
        self.assertTrue(order_id.startswith("ib-"))
        self.assertEqual(request["action"], "place_order")
        self.assertEqual(request["sec_type"], "CASH")
        self.assertEqual(request["symbol"], "USD")
        self.assertEqual(request["currency"], "CNH")
        self.assertEqual(request["exchange"], "IDEALPRO")
        self.assertEqual(request["qty"], 25000)
        self.assertEqual(request["action_type"], "BUY")
        self.assertEqual(request["order_type"], "LMT")
        self.assertEqual(request["lmt_price"], 7.1)
        self.assertEqual(request["client_id"], "multi-market-engine")
        self.assertEqual(request["strategy_id"], "FxStrategy")
        self.assertEqual(request["client_order_id"], order_id)

    def test_send_order_rejects_unsupported_offset(self):
        self.gateway.connect()

        order_id = self.gateway.send_order(
            "STK.AAPL.USD.SMART",
            150.0,
            10,
            Direction.SELL,
            Offset.CLOSETODAY,
        )

        self.assertEqual(order_id, "")

    def test_order_payload_parses_stock_and_future_symbols(self):
        stock_payload = self.gateway._order_payload(
            "AAPL",
            0,
            10,
            Direction.SELL,
            Offset.NONE,
        )
        self.assertEqual(stock_payload["sec_type"], "STK")
        self.assertEqual(stock_payload["symbol"], "AAPL")
        self.assertEqual(stock_payload["currency"], "USD")
        self.assertEqual(stock_payload["exchange"], "SMART")
        self.assertEqual(stock_payload["order_type"], "MKT")
        self.assertNotIn("lmt_price", stock_payload)

        future_payload = self.gateway._order_payload(
            "FUT.ES.USD.CME.202609",
            5000.0,
            1,
            Direction.BUY,
            Offset.OPEN,
        )
        self.assertEqual(future_payload["sec_type"], "FUT")
        self.assertEqual(future_payload["symbol"], "ES")
        self.assertEqual(future_payload["currency"], "USD")
        self.assertEqual(future_payload["exchange"], "CME")
        self.assertEqual(future_payload["expiry"], "202609")
        self.assertEqual(future_payload["order_type"], "LMT")

        silver_payload = self.gateway._order_payload(
            "FUT:SI:202608:COMEX:5000:SI",
            38.25,
            1,
            Direction.BUY,
            Offset.OPEN,
        )
        self.assertEqual(silver_payload["sec_type"], "FUT")
        self.assertEqual(silver_payload["symbol"], "SI")
        self.assertEqual(silver_payload["currency"], "USD")
        self.assertEqual(silver_payload["exchange"], "COMEX")
        self.assertEqual(silver_payload["expiry"], "202608")
        self.assertEqual(silver_payload["multiplier"], "5000")
        self.assertEqual(silver_payload["trading_class"], "SI")

    def test_send_order_uses_contract_registry_conid(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            registry_path = os.path.join(tmpdir, "ib_proxy_contract_registry.json")
            gateway = IbProxyGateway(self.engine, {
                "ZMQ_HOST": "127.0.0.1",
                "ZMQ_PORT": self.zmq_port,
                "ZMQ_REP_PORT": self.zmq_rep_port,
                "IB_PROXY_CONTRACT_REGISTRY_PATH": registry_path,
                "IB_PROXY_PING_ON_CONNECT": False,
            })
            gateway.contract_registry.update_contracts(
                [self.future_contract_metadata()],
                requested_symbols=["FUT:SI:202608:COMEX:5000:SI"],
            )
            gateway.connect()
            thread, request_holder = self.reply_once({"status": "success", "order_id": 321})

            try:
                order_id = gateway.send_order(
                    "FUT:SI:202608:COMEX:5000:SI",
                    38.25,
                    1,
                    Direction.BUY,
                    Offset.OPEN,
                    strategy_id="SilverStrategy",
                )
                thread.join(timeout=2)
            finally:
                gateway.close()

        request = request_holder["request"]
        self.assertTrue(order_id.startswith("ib-"))
        self.assertEqual(request["action"], "place_order")
        self.assertEqual(request["con_id"], 760200615)
        self.assertEqual(request["symbol"], "SI")
        self.assertEqual(request["exchange"], "COMEX")
        self.assertEqual(request["expiry"], "20260827")
        self.assertEqual(request["multiplier"], "5000")
        self.assertEqual(request["trading_class"], "SI")
        self.assertEqual(request["strategy_id"], "SilverStrategy")
        self.assertEqual(request["client_order_id"], order_id)

    def test_cancel_order_sends_command(self):
        self.gateway.connect()
        thread, request_holder = self.reply_once({
            "status": "success",
            "message": "Order 321 cancellation requested",
        })
        order = OrderData(
            symbol="STK.AAPL.USD.SMART",
            exchange="SMART",
            order_id="StockStrategy-1",
            direction=Direction.BUY,
            offset=Offset.OPEN,
            price=150.0,
            volume=10,
            traded=0,
            status=OrderStatus(Status.SUBMITTED),
            order_ref="321",
            gateway_name=self.gateway.gateway_name,
            client_id="multi-market-engine",
            strategy_id="StockStrategy",
            client_order_id="StockStrategy-1",
            broker_order_id="321",
        )

        self.gateway.cancel_order(order, strategy_id="StockStrategy")
        thread.join(timeout=2)

        request = request_holder["request"]
        self.assertEqual(request["action"], "cancel_order")
        self.assertEqual(request["client_order_id"], "StockStrategy-1")
        self.assertEqual(request["broker_order_id"], "321")
        self.assertEqual(request["strategy_id"], "StockStrategy")

    def test_process_sync_done(self):
        self.gateway.connect()
        
        # Give ZMQ some time to connect
        time.sleep(0.5)
        
        topic = "portfolio_sync_done.all"
        payload = {"status": "completed"}
        self.pub_socket.send_string(f"{topic} {json.dumps(payload)}")
        
        # Wait for processing
        time.sleep(0.5)
        
        self.engine.put_position_sync_done.assert_called_with(self.gateway.gateway_name)

    def test_send_command(self):
        self.gateway.connect()

        thread, request_holder = self.reply_once({"status": "success", "request": {"action": "ping", "value": 1}})
        response = self.gateway._send_command("ping", {"value": 1}, timeout_ms=2000)
        thread.join(timeout=2)

        self.assertEqual(response["status"], "success")
        self.assertEqual(request_holder["request"]["action"], "ping")
        self.assertEqual(request_holder["request"]["value"], 1)

    def test_query_account_fetches_snapshot_and_signals_done(self):
        self.gateway.connect()
        response = {
            "status": "success",
            "data": [
                {
                    "account": "DU12345",
                    "tag": "NetLiquidation",
                    "value": "100000.0",
                    "currency": "USD",
                },
                {
                    "account": "DU12345",
                    "tag": "AvailableFunds",
                    "value": "90000.0",
                    "currency": "USD",
                },
            ],
        }
        thread, request_holder = self.reply_once(response)

        self.gateway.query_account()
        thread.join(timeout=2)

        self.assertEqual(request_holder["request"]["action"], "get_account")
        self.engine.put_account.assert_called_once()
        account = self.engine.put_account.call_args[0][0]
        self.assertIsInstance(account, AccountData)
        self.assertEqual(account.account_id, "DU12345")
        self.assertEqual(account.balance, 100000.0)
        self.engine.put_account_sync_done.assert_called_once_with(self.gateway.gateway_name)

    def test_query_position_fetches_snapshot_and_signals_done(self):
        self.gateway.connect()
        response = {
            "status": "success",
            "data": [
                {
                    "account": "DU12345",
                    "symbol": "USD",
                    "currency": "CNH",
                    "secType": "CASH",
                    "exchange": "IDEALPRO",
                    "conId": 123,
                    "position": -25000,
                    "avgCost": 7.1,
                }
            ],
        }
        thread, request_holder = self.reply_once(response)

        self.gateway.query_position()
        thread.join(timeout=2)

        self.assertEqual(request_holder["request"]["action"], "get_positions")
        self.engine.put_position.assert_called_once()
        pos = self.engine.put_position.call_args[0][0]
        self.assertIsInstance(pos, PositionData)
        self.assertEqual(pos.symbol, "CASH.USD.CNH.IDEALPRO")
        self.assertEqual(pos.volume, 25000)
        self.assertEqual(pos.direction, Direction.SELL)
        self.assertEqual(pos.account_id, "DU12345")
        self.assertTrue(pos.is_query_snapshot)
        self.engine.put_position_query_sync_done.assert_called_once_with(
            self.gateway.gateway_name,
            "",
        )

    def test_failed_position_query_does_not_signal_done(self):
        self.gateway._send_command = MagicMock(
            side_effect=RuntimeError("position query failed")
        )

        self.gateway.query_position()

        self.engine.put_position.assert_not_called()
        self.engine.put_position_query_sync_done.assert_not_called()

    def test_query_order_fetches_snapshot_and_filters_pending(self):
        self.gateway.connect()
        response = {
            "status": "success",
            "data": [
                {
                    "account": "DU12345",
                    "symbol": "AAPL",
                    "currency": "USD",
                    "secType": "STK",
                    "exchange": "SMART",
                    "order_id": 321,
                    "orderRef": "active-ref",
                    "action": "SELL",
                    "orderType": "LMT",
                    "lmtPrice": 151.0,
                    "totalQuantity": 10,
                    "filled": 0,
                    "remaining": 10,
                    "status": "Submitted",
                },
                {
                    "account": "DU12345",
                    "symbol": "MSFT",
                    "currency": "USD",
                    "secType": "STK",
                    "exchange": "SMART",
                    "order_id": 322,
                    "action": "BUY",
                    "orderType": "LMT",
                    "lmtPrice": 250.0,
                    "totalQuantity": 5,
                    "filled": 5,
                    "remaining": 0,
                    "status": "Filled",
                },
            ],
        }
        thread, request_holder = self.reply_once(response)

        self.gateway.query_order()
        thread.join(timeout=2)

        self.assertEqual(request_holder["request"]["action"], "get_orders")
        self.engine.put_order.assert_called_once()
        order = self.engine.put_order.call_args[0][0]
        self.assertIsInstance(order, OrderData)
        self.assertEqual(order.symbol, "STK.AAPL.USD.SMART")
        self.assertEqual(order.order_id, "active-ref")
        self.assertEqual(order.broker_order_id, "321")
        self.assertEqual(order.direction, Direction.SELL)
        self.assertEqual(order.status.value, Status.SUBMITTED)

    def test_query_order_accepts_order_query_status_enum(self):
        self.gateway.connect()
        response = {"status": "success", "data": []}
        thread, request_holder = self.reply_once(response)

        self.gateway.query_order(status=OrderQueryStatus.ALL)
        thread.join(timeout=2)

        self.assertEqual(request_holder["request"]["action"], "get_orders")


@pytest.mark.integration
@unittest.skipUnless(
    _truthy(os.getenv("RUN_IB_PROXY_INTEGRATION", "")),
    "Set RUN_IB_PROXY_INTEGRATION=1 to run against an external ib-proxy",
)
class TestExternalIbProxyIntegration(unittest.TestCase):
    def setUp(self):
        self.engine = EngineStub()
        self.config = {
            "ZMQ_HOST": os.getenv("ZMQ_HOST", "127.0.0.1"),
            "ZMQ_PORT": os.getenv("ZMQ_PORT", "5555"),
            "ZMQ_REP_PORT": os.getenv("ZMQ_REP_PORT", "5556"),
        }
        self.gateway = IbProxyGateway(self.engine, self.config)

    def tearDown(self):
        self.gateway.close()

    def _send_external_command(self, action: str, payload=None, timeout_ms: int = 5000):
        try:
            return self.gateway._send_command(action, payload, timeout_ms=timeout_ms)
        except TimeoutError as exc:
            self.fail(
                f"{exc}. Check external ib-proxy command endpoint "
                f"{self.config['ZMQ_HOST']}:{self.config['ZMQ_REP_PORT']}."
            )

    def _order_payload_from_env(self):
        required = [
            "IB_PROXY_TEST_ORDER_SYMBOL",
            "IB_PROXY_TEST_ORDER_QTY",
            "IB_PROXY_TEST_ORDER_LMT_PRICE",
        ]
        missing = [name for name in required if not os.getenv(name)]
        if missing:
            self.skipTest(f"Missing order test env vars: {', '.join(missing)}")

        payload = {
            "symbol": os.environ["IB_PROXY_TEST_ORDER_SYMBOL"],
            "sec_type": os.getenv("IB_PROXY_TEST_ORDER_SEC_TYPE", "STK"),
            "exchange": os.getenv("IB_PROXY_TEST_ORDER_EXCHANGE", "SMART"),
            "currency": os.getenv("IB_PROXY_TEST_ORDER_CURRENCY", "USD"),
            "qty": float(os.environ["IB_PROXY_TEST_ORDER_QTY"]),
            "action_type": os.getenv("IB_PROXY_TEST_ORDER_ACTION", "BUY"),
            "order_type": "LMT",
            "lmt_price": float(os.environ["IB_PROXY_TEST_ORDER_LMT_PRICE"]),
            "client_id": "ib-proxy-integration-test",
            "strategy_id": "IbProxyIntegrationStrategy",
            "client_order_id": f"ib-proxy-integration-{int(time.time() * 1000)}",
        }

        expiry = os.getenv("IB_PROXY_TEST_ORDER_EXPIRY")
        if expiry:
            payload["expiry"] = expiry

        return payload

    def test_external_proxy_account_command(self):
        self.assertTrue(self.gateway.connect())

        response = self._send_external_command("get_account")

        self.assertEqual(response.get("status"), "success", response)
        self.assertIsInstance(response.get("data"), list)

    @unittest.skipUnless(
        _truthy(os.getenv("RUN_IB_PROXY_ORDER_INTEGRATION", "")),
        "Set RUN_IB_PROXY_ORDER_INTEGRATION=1 and explicit order env vars to place a test order",
    )
    def test_external_proxy_place_limit_order_then_cancel(self):
        self.assertTrue(self.gateway.connect())

        order_response = self._send_external_command(
            "place_order",
            self._order_payload_from_env(),
            timeout_ms=10000,
        )

        self.assertEqual(order_response.get("status"), "success", order_response)
        order_id = order_response.get("order_id")
        self.assertIsNotNone(order_id, order_response)
        client_order_id = order_response.get("client_order_id")
        self.assertIsNotNone(client_order_id, order_response)

        cancel_response = self._send_external_command(
            "cancel_order",
            {
                "client_id": "ib-proxy-integration-test",
                "strategy_id": "IbProxyIntegrationStrategy",
                "client_order_id": client_order_id,
                "broker_order_id": order_id,
            },
            timeout_ms=10000,
        )

        self.assertEqual(cancel_response.get("status"), "success", cancel_response)

    def test_external_proxy_positions_command(self):
        self.assertTrue(self.gateway.connect())

        response = self._send_external_command("get_positions")

        self.assertEqual(response.get("status"), "success", response)
        self.assertIsInstance(response.get("data"), list)

    def test_external_proxy_orders_command(self):
        self.assertTrue(self.gateway.connect())

        response = self._send_external_command("get_orders")

        self.assertEqual(response.get("status"), "success", response)
        self.assertIsInstance(response.get("data"), list)

def _ib_status_gateway(tmp_path):
    engine = MagicMock()
    engine.logger = MagicMock()
    gateway = IbProxyGateway(
        engine,
        {"IB_PROXY_CONTRACT_REGISTRY_PATH": str(tmp_path / "registry.json")},
    )
    gateway.connected = True
    gateway.active = True
    return gateway, engine


def _ib_session_payload(**overrides):
    """Flat status.IB body published by ibkr-proxy."""
    payload = {
        "gateway_name": "IB",
        "ib_connected": False,
        "md_enabled": True,
        "td_enabled": True,
        "reason": "Trading connection to TWS/IB Gateway lost",
    }
    payload.update(overrides)
    return payload


def _ib_status_frame(payload):
    return f"status.IB {json.dumps(payload)}"


@pytest.mark.parametrize(
    "status",
    [
        "TD_DISCONNECTED",
        "td_disconnected",
        "TD_AUTH_FAILED",
        "TD_LOGIN_FAILED",
        "SETTLEMENT_CONFIRM_FAILED",
    ],
)
def test_ib_trader_session_status_requests_engine_halt(tmp_path, status):
    gateway, engine = _ib_status_gateway(tmp_path)
    payload = _ib_session_payload(status=status, error_code=504)

    gateway._handle_pub_message(_ib_status_frame(payload))

    assert gateway.connected is False
    assert gateway.active is False
    assert gateway._trader_session_halted is True
    engine.halt_trader_session.assert_called_once()
    gateway_name, reason = engine.halt_trader_session.call_args.args
    assert gateway_name == "IB_PROXY"
    assert status.upper() in reason
    assert "Trading connection to TWS/IB Gateway lost" in reason


def test_ib_server_disconnect_halts_while_api_socket_stays_up(tmp_path):
    gateway, engine = _ib_status_gateway(tmp_path)
    payload = _ib_session_payload(
        status="TD_DISCONNECTED",
        ib_connected=True,
        reason="Connectivity between IB and TWS has been lost",
        error_code=1100,
        error_message="Connectivity between IB and TWS has been lost",
    )

    gateway._handle_pub_message(_ib_status_frame(payload))

    engine.halt_trader_session.assert_called_once()
    assert "1100" not in engine.halt_trader_session.call_args.args[1]
    assert "Connectivity between IB and TWS has been lost" in (
        engine.halt_trader_session.call_args.args[1]
    )
    assert gateway._trader_session_halted is True
    assert gateway.connected is False


def test_ib_missing_status_and_market_data_disconnect_do_not_halt(tmp_path):
    gateway, engine = _ib_status_gateway(tmp_path)

    gateway._handle_pub_message(
        _ib_status_frame(
            _ib_session_payload(
                ib_connected=True,
                reason="Successfully connected to IB Gateway.",
            )
        )
    )
    gateway._handle_pub_message(
        _ib_status_frame(
            _ib_session_payload(
                status="MD_DISCONNECTED",
                ib_connected=True,
                reason="Market data farm connection is broken",
                error_code=2103,
            )
        )
    )

    engine.halt_trader_session.assert_not_called()
    assert gateway.connected is True
    assert gateway.active is True
    assert gateway._trader_session_halted is False


def test_ib_reconnect_notice_does_not_clear_trader_halt(tmp_path):
    gateway, engine = _ib_status_gateway(tmp_path)
    gateway._handle_pub_message(
        _ib_status_frame(
            _ib_session_payload(
                status="TD_DISCONNECTED",
                reason="Trading connection to TWS/IB Gateway lost",
            )
        )
    )
    gateway.connected = True

    gateway._handle_pub_message(
        _ib_status_frame(
            _ib_session_payload(
                ib_connected=True,
                reason="Reconnected to IB Gateway.",
            )
        )
    )
    gateway._handle_pub_message(
        _ib_status_frame(
            _ib_session_payload(
                status="TD_LOGIN_FAILED",
                reason="Reconnection failed: timeout",
                error_message="timeout",
            )
        )
    )

    engine.halt_trader_session.assert_called_once()
    assert gateway.connected is False
    assert gateway._trader_session_halted is True
    assert gateway.active is False
    gateway._send_command = MagicMock()
    assert (
        gateway.send_order("AAPL", 100.0, 1, Direction.BUY, Offset.NONE, "arb")
        == ""
    )
    gateway._send_command.assert_not_called()


def test_ib_td_disconnected_hard_stops_engine(tmp_path):
    engine = TradingEngine(strategies_dir="tests/mock_strategies")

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
    engine.strategy_manager.strategies["arb"] = strategy
    engine.active = True
    gateway = IbProxyGateway(
        engine,
        {"IB_PROXY_CONTRACT_REGISTRY_PATH": str(tmp_path / "registry.json")},
    )
    gateway.connected = True
    gateway.active = True
    engine.add_gateway("IB_PROXY", gateway)

    gateway._handle_pub_message(
        _ib_status_frame(
            _ib_session_payload(
                status="TD_LOGIN_FAILED",
                reason="Failed to connect to IB Gateway: timeout",
                error_message="timeout",
            )
        )
    )
    gateway._handle_pub_message(
        _ib_status_frame(
            _ib_session_payload(
                ib_connected=True,
                reason="Reconnected to IB Gateway.",
            )
        )
    )

    assert engine.halted is True
    assert engine.active is False
    assert engine.exit_code == -1
    assert "TD_LOGIN_FAILED" in engine.fatal_error
    assert "Failed to connect to IB Gateway: timeout" in engine.fatal_error
    assert strategy.stopped == 1
    assert strategy.active is False
    assert gateway.connected is False
    assert (
        engine.send_order(
            "AAPL",
            100.0,
            1,
            Direction.BUY,
            Offset.NONE,
            "IB_PROXY",
            "arb",
        )
        == ""
    )

if __name__ == "__main__":
    unittest.main()
