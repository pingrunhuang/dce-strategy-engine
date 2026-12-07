import os

from getconfig import get_config, split
from openctp_ctp import thosttraderapi as tdapi
from openctp_ctp import thostmduserapi as mdapi
from ctp_trader import CTraderSpi
from ctp_md import CMdSpi

os.environ["LANG"] = "C.UTF-8"
os.environ["LC_ALL"] = "C.UTF-8"
try:
    locale.setlocale(locale.LC_ALL, 'C.UTF-8')
except:
    pass

BASE_DIR = os.path.dirname(os.path.abspath(__file__))


def ensure_flow_path(dirname):
    path = os.path.join(BASE_DIR, dirname)
    os.makedirs(path, exist_ok=True)
    return path


def normalize_front(front):
    if not front:
        return front
    if "://" in front:
        return front
    return f"tcp://{front}"

def main():
    while True:
        print("\n请选择连接行情/交易:")
        print("1.连接交易")
        print("2.连接行情")
        print("0.退出")
        choice = input("请输入: ")
        
        if choice == '0':
            break
        elif choice == '1':
            run_trader()
        elif choice == '2':
            run_md()
        else:
            print("输入有误")

def run_md():
    front = normalize_front(get_config("config", "FrontMdAddr"))
    user_id = get_config("config", "UserID")
    password = get_config("config", "Password")
    broker_id = get_config("config", "BrokerID")
    
    print(f"Connecting to MD: {front}")
    api = mdapi.CThostFtdcMdApi.CreateFtdcMdApi(ensure_flow_path("flow_md/"))
    
    instrument_raw = input("请输入合约号，多个合约请以':'分隔 (回车使用config.ini默认): ")
    if not instrument_raw:
        instrument_raw = get_config("config", "InstrumentID")
    instrument_ids = split(instrument_raw, ":")
    
    spi = CMdSpi(api, user_id, password, broker_id, instrument_ids)
    api.RegisterSpi(spi)
    api.RegisterFront(front)
    api.Init()
    
    print("开始接收行情 (按 Ctrl+C 退出)...")
    try:
        for tick in spi.get_ticks():
            print(f"Tick: {tick['InstrumentID']} | Price: {tick['LastPrice']} | Volume: {tick['Volume']} | Time: {tick['UpdateTime']}.{tick['UpdateMillisec']:03d}")
    except KeyboardInterrupt:
        print("\n停止接收行情")
    
    api.Release()

def run_trader():
    config_section = input("输入认证信息在config里面的section:")
    if not config_section:
        config_section = "config"
    front = normalize_front(get_config(config_section, "FrontTdAddr"))
    broker_id = get_config(config_section, "BrokerID")
    user_id = get_config(config_section, "UserID")
    password = get_config(config_section, "Password")
    app_id = get_config(config_section, "AppID")
    auth_code = get_config(config_section, "AuthCode")
    investor_id = get_config(config_section, "InvestorID")

    print(f"Connecting to Trader: {front}")
    api = tdapi.CThostFtdcTraderApi.CreateFtdcTraderApi(ensure_flow_path("flow_td/"))
    spi = CTraderSpi(api)
    api.RegisterSpi(spi)
    api.SubscribePrivateTopic(tdapi.THOST_TERT_QUICK)
    api.SubscribePublicTopic(tdapi.THOST_TERT_QUICK)
    api.RegisterFront(front)
    api.Init()
    
    # Wait for connection
    if not spi.event.wait(10):
        print("Connect timeout")
        return
    spi.event.clear()

    while True:
        print("\n--- 交易模式 ---")
        if not spi.is_authenticated:
            print("1. 认证 (ReqAuthenticate)")
        if not spi.is_logged_in:
            print("2. 登录 (ReqUserLogin)")
        if spi.is_logged_in:
            print("3. 结算单确认")
            print("4. 报单 (限价单)")
            print("5. 查询资金账户")
            print("6. 查询持仓")
            print("7. 查询合约")
            print("8. 撤单 (交易所 OrderSysID)")
            print("9. 查询报单")
        print("0. 返回主菜单")
        
        t_choice = input("请输入: ")
        
        if t_choice == '0':
            api.Release()
            break
        elif t_choice == '1':
            req = tdapi.CThostFtdcReqAuthenticateField()
            req.BrokerID = broker_id
            req.UserID = user_id
            req.AppID = app_id
            req.AuthCode = auth_code
            api.ReqAuthenticate(req, 1)
            spi.event.wait()
            spi.event.clear()
        elif t_choice == '2':
            req = tdapi.CThostFtdcReqUserLoginField()
            req.BrokerID = broker_id
            req.UserID = user_id
            req.Password = password
            api.ReqUserLogin(req, 2)
            spi.event.wait()
            spi.event.clear()
        elif t_choice == '3' and spi.is_logged_in:
            req = tdapi.CThostFtdcSettlementInfoConfirmField()
            req.BrokerID = broker_id
            req.InvestorID = investor_id
            api.ReqSettlementInfoConfirm(req, 3)
            spi.event.wait()
            spi.event.clear()
        elif t_choice == '4' and spi.is_logged_in:
            # Simple Order Insert
            instrument = input("合约代码 (默认IF2606): ") or "IF2606"
            price = float(input("价格: "))
            volume = int(input("数量 (默认1): ") or "1")
            direction = input("方向 (0:买, 1:卖, 默认0): ") or "0"
            
            req = tdapi.CThostFtdcInputOrderField()
            req.BrokerID = broker_id
            req.InvestorID = investor_id
            req.InstrumentID = instrument
            spi.order_ref += 1
            req.OrderRef = str(spi.order_ref)
            req.UserID = user_id
            req.OrderPriceType = tdapi.THOST_FTDC_OPT_LimitPrice
            req.Direction = tdapi.THOST_FTDC_D_Buy if direction == '0' else tdapi.THOST_FTDC_D_Sell
            req.CombOffsetFlag = tdapi.THOST_FTDC_OF_Open
            req.CombHedgeFlag = tdapi.THOST_FTDC_HF_Speculation
            req.LimitPrice = price
            req.VolumeTotalOriginal = volume
            req.TimeCondition = tdapi.THOST_FTDC_TC_GFD
            req.VolumeCondition = tdapi.THOST_FTDC_VC_AV
            req.MinVolume = 1
            req.ContingentCondition = tdapi.THOST_FTDC_CC_Immediately
            req.ForceCloseReason = tdapi.THOST_FTDC_FCC_NotForceClose
            req.IsAutoSuspend = 0
            req.UserForceClose = 0
            
            api.ReqOrderInsert(req, 4)
            print(f"已发送报单: Instrument={instrument}, OrderRef={req.OrderRef}")
        elif t_choice == '5' and spi.is_logged_in:
            req = tdapi.CThostFtdcQryTradingAccountField()
            req.BrokerID = broker_id
            req.InvestorID = investor_id
            api.ReqQryTradingAccount(req, 5)
            spi.event.wait()
            spi.event.clear()
        elif t_choice == '6' and spi.is_logged_in:
            req = tdapi.CThostFtdcQryInvestorPositionField()
            req.BrokerID = broker_id
            req.InvestorID = investor_id
            api.ReqQryInvestorPosition(req, 6)
            spi.event.wait()
            spi.event.clear()
        elif t_choice == '7' and spi.is_logged_in:
            instr = input("合约代码 (留空查询全部): ")
            req = tdapi.CThostFtdcQryInstrumentField()
            req.InstrumentID = instr
            api.ReqQryInstrument(req, 7)
            spi.event.wait()
            spi.event.clear()
        elif t_choice == '8' and spi.is_logged_in:
            # Order Action (Cancel by OrderSysID)
            print("\n--- 交易所撤单 (OrderSysID) ---")
            exchange_id = input("交易所代码 (如 SHFE, INE, CFFEX, DCE, CZCE): ")
            order_sys_id = input("交易所单号 (OrderSysID): ")
            
            if not exchange_id or not order_sys_id:
                print("错误: 交易所代码和交易所单号均为必填项")
                continue

            req = tdapi.CThostFtdcInputOrderActionField()
            req.BrokerID = broker_id
            req.InvestorID = investor_id
            req.UserID = user_id
            #req.InstrumentID = instrument
            req.ExchangeID = exchange_id.strip()
            req.OrderSysID = order_sys_id
            req.ActionFlag = tdapi.THOST_FTDC_AF_Delete
            
            spi.action_ref += 1
            req.OrderActionRef = spi.action_ref
            
            api.ReqOrderAction(req, 8)
            print(f"已发送撤单请求: Exchange={exchange_id}, OrderSysID={order_sys_id}")
        elif t_choice == '9' and spi.is_logged_in:
            instr = input("输入合约代码 (留空不限制): ").strip()
            sys_id = input("输入交易所单号 OrderSysID (留空不限制): ").strip()
            status_filter = input("输入本地过滤状态 (all, pending, traded, cancelled, 默认all): ").strip().lower() or "all"
            
            request_id = 9
            spi.request_filters[request_id] = status_filter
            
            req = tdapi.CThostFtdcQryOrderField()
            req.BrokerID = broker_id
            req.InvestorID = investor_id
            if instr:
                req.InstrumentID = instr
            if sys_id:
                req.OrderSysID = sys_id
                
            api.ReqQryOrder(req, request_id)
            spi.event.wait()
            spi.event.clear()

if __name__ == "__main__":
    main()
