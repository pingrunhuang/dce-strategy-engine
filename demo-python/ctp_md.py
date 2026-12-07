import queue
import openctp_ctp.thostmduserapi as mdapi

class CMdSpi(mdapi.CThostFtdcMdSpi):
    def __init__(self, api, user_id, password, broker_id, instrument_ids):
        super().__init__()
        self.api = api
        self.user_id = user_id
        self.password = password
        self.broker_id = broker_id
        self.instrument_ids = instrument_ids
        self.tick_queue = queue.Queue()

    def OnFrontConnected(self):
        print("Md Front Connected")
        req = mdapi.CThostFtdcReqUserLoginField()
        req.BrokerID = self.broker_id
        req.UserID = self.user_id
        req.Password = self.password
        self.api.ReqUserLogin(req, 0)

    def OnRspUserLogin(self, pRspUserLogin, pRspInfo, nRequestID, bIsLast):
        if pRspInfo and pRspInfo.ErrorID != 0:
            print(f"Md Login Failed: {pRspInfo.ErrorMsg}")
        else:
            print("Md Login Success")
            if self.instrument_ids:
                self.api.SubscribeMarketData([s.encode('utf-8') for s in self.instrument_ids], len(self.instrument_ids))

    def OnRspSubMarketData(self, pSpecificInstrument, pRspInfo, nRequestID, bIsLast):
        if pRspInfo and pRspInfo.ErrorID != 0:
            print(f"Subscribe Failed: {pRspInfo.ErrorMsg}")
        else:
            print(f"Subscribed: {pSpecificInstrument.InstrumentID}")

    def OnRtnDepthMarketData(self, pDepthMarketData):
        if pDepthMarketData:
            # We copy the data because the pointer might be reused/invalidated after the callback
            tick = {
                'InstrumentID': pDepthMarketData.InstrumentID,
                'LastPrice': pDepthMarketData.LastPrice,
                'Volume': pDepthMarketData.Volume,
                'UpdateTime': pDepthMarketData.UpdateTime,
                'UpdateMillisec': pDepthMarketData.UpdateMillisec,
                'BidPrice1': pDepthMarketData.BidPrice1,
                'BidVolume1': pDepthMarketData.BidVolume1,
                'AskPrice1': pDepthMarketData.AskPrice1,
                'AskVolume1': pDepthMarketData.AskVolume1,
            }
            self.tick_queue.put(tick)

    def OnFrontDisconnected(self, nReason):
        print(f"Md Front Disconnected: {nReason}")
        self.tick_queue.put(None)  # Signal end of stream

    def get_ticks(self):
        while True:
            tick = self.tick_queue.get()
            if tick is None:
                break
            yield tick
