import threading

import openctp_ctp.thosttraderapi as tdapi

class CTraderSpi(tdapi.CThostFtdcTraderSpi):
    def __init__(self, api: tdapi.CThostFtdcTraderApi):
        super().__init__()
        self.api: tdapi.CThostFtdcTraderApi = api
        self.front_id = 0
        self.session_id = 0
        self.order_ref = 0
        self.action_ref = 0
        self.is_logged_in = False
        self.is_authenticated = False
        self.event = threading.Event()
        
        # 跟踪查询请求的过滤条件
        self.request_filters = {} 

    def OnFrontConnected(self):
        print("Trader Front Connected")
        self.event.set()

    def OnFrontDisconnected(self, nReason):
        print(f"Trader Front Disconnected: {nReason}")
        self.is_logged_in = False

    def OnRspAuthenticate(self, pRspAuthenticateField, pRspInfo, nRequestID, bIsLast):
        if pRspInfo and pRspInfo.ErrorID != 0:
            print(f"Authenticate Failed: {pRspInfo.ErrorMsg}")
        else:
            print("Authenticate Success")
            self.is_authenticated = True
        self.event.set()

    def OnRspUserLogin(self, pRspUserLogin, pRspInfo, nRequestID, bIsLast):
        if pRspInfo and pRspInfo.ErrorID != 0:
            print(f"Trader Login Failed: {pRspInfo.ErrorMsg}")
        else:
            print(f"Trader Login Success, TradingDay: {pRspUserLogin.TradingDay}")
            self.front_id = pRspUserLogin.FrontID
            self.session_id = pRspUserLogin.SessionID
            self.order_ref = int(pRspUserLogin.MaxOrderRef or "0")
            self.is_logged_in = True
        self.event.set()

    def OnRspUserLogout(self, pUserLogout, pRspInfo, nRequestID, bIsLast):
        print("Trader Logout Success")
        self.is_logged_in = False
        self.event.set()

    def OnRspSettlementInfoConfirm(self, pSettlementInfoConfirm, pRspInfo, nRequestID, bIsLast):
        print("Settlement Info Confirmed")
        self.event.set()

    def OnRspOrderInsert(self, pInputOrder, pRspInfo, nRequestID, bIsLast):
        if pRspInfo and pRspInfo.ErrorID != 0:
            print(f"Order Insert Failed: {pRspInfo.ErrorMsg}")
        else:
            print(f"Order Insert Rsp Success: {pInputOrder.OrderRef}")

    def OnRspOrderAction(self, pInputOrderAction, pRspInfo, nRequestID, bIsLast):
        if pRspInfo and pRspInfo.ErrorID != 0:
            print(f"Order Action Failed: {pRspInfo.ErrorMsg}")
        else:
            print(f"Order Action Rsp Success: {pInputOrderAction.OrderRef}")

    def OnRtnOrder(self, pOrder):
        print(f"OnRtnOrder: {pOrder.InstrumentID} {pOrder.StatusMsg} Ref: '{pOrder.OrderRef}' SysID: '{pOrder.OrderSysID}' Exchange: '{pOrder.ExchangeID}'")

    def OnRtnTrade(self, pTrade):
        print(f"OnRtnTrade: {pTrade.InstrumentID} Price: {pTrade.Price} Volume: {pTrade.Volume}")

    def OnRspQryTradingAccount(self, pTradingAccount, pRspInfo, nRequestID, bIsLast):
        if pTradingAccount:
            print(f"Account: {pTradingAccount.AccountID} Balance: {pTradingAccount.Balance} Available: {pTradingAccount.Available}")
        if bIsLast:
            self.event.set()

    def OnRspQryInvestorPosition(self, pInvestorPosition, pRspInfo, nRequestID, bIsLast):
        if pInvestorPosition:
            dir_map = {'1': '净', '2': '多', '3': '空'}
            direction = dir_map.get(pInvestorPosition.PosiDirection, pInvestorPosition.PosiDirection)
            print(f"Position: {pInvestorPosition.InstrumentID} Direction: {direction} Total: {pInvestorPosition.Position} Today: {pInvestorPosition.TodayPosition}")
        if bIsLast:
            self.event.set()

    def OnRspQryInstrument(self, pInstrument, pRspInfo, nRequestID, bIsLast):
        if pInstrument:
            print(f"Instrument: {pInstrument.InstrumentID} Exchange: {pInstrument.ExchangeID} PriceTick: {pInstrument.PriceTick}")
        if bIsLast:
            self.event.set()

    def OnRspQryOrder(self, pOrder, pRspInfo, nRequestID, bIsLast):
        if pOrder:
            # 获取请求时的过滤状态
            req_status = self.request_filters.get(nRequestID, "all")
            
            # CTP 状态码与逻辑映射
            # '0':全部成交, '1':部分成交还在队列, '3':未成交还在队列, '5':撤单
            order_status = pOrder.OrderStatus
            
            keep = False
            if req_status == "all":
                keep = True
            elif req_status == "pending":
                if order_status in ('1', '3'):
                    keep = True
            elif req_status == "traded":
                if order_status == '0':
                    keep = True
            elif req_status == "cancelled":
                if order_status == '5':
                    keep = True
            
            if keep:
                # 收集所有非私有且非方法的字段值
                fields = []
                for attr in dir(pOrder):
                    if not attr.startswith("_") and attr != "this":
                        val = getattr(pOrder, attr)
                        if not callable(val):
                            fields.append(f"{attr}:{val}")
                # 将该订单的所有信息连成一行打印
                print(" | ".join(fields))
                
        if bIsLast:
            self.request_filters.pop(nRequestID, None)
            self.event.set()
    