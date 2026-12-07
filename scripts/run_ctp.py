import time
import os
import threading
from dotenv import load_dotenv
from src.engine import TradingEngine
from src.gateways.ctp import CtpGateway
from src.strategies.base_strategy import BaseStrategy
from src.models import (
    AccountData,
    Direction,
    Offset,
    OrderData,
    PositionData,
    Status,
    TickData,
    TradeData,
)

load_dotenv()

class TestStrategy(BaseStrategy):
    def __init__(self, engine, name, settings):
        super().__init__(engine, name, settings)
        self.tick_event = threading.Event()
        self.order_event = threading.Event()
        self.account_event = threading.Event()
        self.position_event = threading.Event()
        
        self.last_tick = None
        self.last_order = None
        self.last_account = None
        self.last_position = None

    def on_tick(self, tick: TickData):
        self.logger.info(f"TestStrategy 收到行情: {tick.symbol} {tick.last_price}")
        self.last_tick = tick
        self.tick_event.set()

    def on_order(self, order: OrderData):
        self.logger.info(f"TestStrategy 收到报单更新: {order.symbol} {order.status.value.name}")
        self.last_order = order
        self.order_event.set()

    def on_trade(self, trade: TradeData):
        self.logger.info(f"TestStrategy 收到成交回报: {trade.symbol} {trade.price}")

    def on_account(self, account: AccountData):
        self.logger.info(f"TestStrategy 收到资金更新: {account.balance}")
        self.last_account = account
        self.account_event.set()

    def on_position(self, position: PositionData):
        self.logger.info(f"TestStrategy 收到持仓更新: {position.symbol} {position.volume}")
        self.last_position = position
        self.position_event.set()

def test_ctp():
    config = {
        "ZMQ_HOST": os.getenv("CTP_PROXY_HOST", "127.0.0.1"),
        "ZMQ_PUB_PORT": int(os.getenv("CTP_PROXY_PUB_PORT", "5565")),
        "ZMQ_REP_PORT": int(os.getenv("CTP_PROXY_REP_PORT", "5566")),
        "ClientID": os.getenv("CTP_PROXY_CLIENT_ID", "ctp-smoke-test"),
        "StrategyID": os.getenv("CTP_PROXY_STRATEGY_ID", "smoke-test"),
        "CommandTimeoutMs": int(
            os.getenv("CTP_PROXY_COMMAND_TIMEOUT_MS", "10000")
        ),
        "HeartbeatIntervalSeconds": float(
            os.getenv("CTP_PROXY_HEARTBEAT_INTERVAL_SECONDS", "10")
        ),
        "Symbols": ["IF2606", "rb2410"] # 使用 SimNow 常用合约
    }

    engine = TradingEngine()
    
    # 手动添加并初始化策略
    strategy = TestStrategy(engine, "TestStrategy", {"symbols": "IF2606"})
    engine.strategy_manager.strategies["TestStrategy"] = strategy
    strategy.on_start()
    
    ctp_gateway = CtpGateway(engine, config)
    engine.add_gateway("CTP", ctp_gateway)
    
    print("\n1. 正在连接 CTP...")
    if not ctp_gateway.connect(timeout=15):
        print("连接失败")
        return

    engine.start() # 开启事件循环
    
    try:
        # Test 1: Market Data
        print("\n2. 测试行情接收 (等待 10s)...")
        if strategy.tick_event.wait(timeout=10):
            print(f"成功接收行情: {strategy.last_tick.symbol} 价格: {strategy.last_tick.last_price}")
        else:
            print("行情接收超时")

        # Test 2: Balance Query
        print("\n3. 测试查询资金...")
        strategy.query_account()
        if strategy.account_event.wait(timeout=5):
            print(f"成功查询资金: 余额={strategy.last_account.balance}, 可用={strategy.last_account.available}")
        else:
            print("查询资金超时")

        # Test 3: Position Query
        print("\n4. 测试查询持仓...")
        strategy.query_position()
        if strategy.position_event.wait(timeout=5):
            print(f"成功查询持仓: {strategy.last_position.symbol} 数量={strategy.last_position.volume}")
        else:
            print("查询持仓或无持仓")

        # Test 4: Place Order (Limit Order with ridiculous price to avoid execution)
        if strategy.last_tick:
            print("\n5. 测试发单 (限价单)...")
            symbol = strategy.last_tick.symbol
            # 发一个远低于市价的买单，或者远高于市价的卖单，确保不会成交
            price = strategy.last_tick.last_price * 0.9 
            order_ref = strategy.send_order(
                symbol,
                Direction.BUY,
                Offset.OPEN,
                price,
                1,
            )
            print(f"已发送报单，本地引用: {order_ref}")
            if strategy.order_event.wait(timeout=5):
                print(f"收到报单响应: 状态={strategy.last_order.status.value.name}, 消息={strategy.last_order.status.msg}")
                
                # Test 5: Cancel Order
                if strategy.last_order.status.value != Status.REJECTED:
                    print("\n6. 测试撤单...")
                    strategy.order_event.clear()
                    strategy.cancel_order(strategy.last_order)
                    if strategy.order_event.wait(timeout=5):
                        print(f"撤单成功，当前状态: {strategy.last_order.status.value.name}")
                    else:
                        print("撤单超时")
            else:
                print("发单响应超时")

    finally:
        print("\n正在停止引擎...")
        engine.stop()
        print("测试完成")

if __name__ == "__main__":
    test_ctp()
