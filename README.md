uv run python -m src.run_ctp_gateway
  1. 交易流水类（核心：必记）
  这是最重要的数据，用于审计和算账。
   * 委托记录 (Orders)：记录每一笔报单的完整生命周期。
       * 字段：本地单号 (OrderRef)、报单引用、交易所单号 (OrderSysID)、合约代码、买卖方向、开平标志、报单价格、报单数量、状态（已报、撤单、错单）、状态信息、报单时间。
   * 成交记录 (Trades)：真实的钱变动依据。
       * 字段：成交编号 (TradeID)、委托编号 (OrderSysID)、成交价格、成交数量、成交金额、手续费（如果能算出）、成交时间。

# 启动前端

## Web UI

The Spread Monitor frontend is a single-page app (Vue 3 + Chart.js) that displays spread charts and real-time logs.

### Start with Docker (recommended)

```bash
# Host nginx → backend on 127.0.0.1:8000 (frontend profile stays off, no host port)
MONITOR_AUTH_USER=admin MONITOR_AUTH_PASSWORD='<strong-password>' \
MONITOR_SESSION_SECRET='<at-least-32-random-characters>' docker compose up --build

# Optional in-compose nginx on host port 80
MONITOR_AUTH_USER=admin MONITOR_AUTH_PASSWORD='<strong-password>' \
MONITOR_SESSION_SECRET='<at-least-32-random-characters>' docker compose --profile frontend up --build
```

### Start frontend only (connect to remote backend)

```bash
docker build -t spread-frontend -f docker/frontend/Dockerfile .
docker run -p 80:80 \
  -e BACKEND_HOST=<engine-host-ip> \
  spread-frontend
```

### Start without Docker

```bash
MONITOR_AUTH_USER=admin MONITOR_AUTH_PASSWORD='<strong-password>' \
  MONITOR_SESSION_SECRET='<at-least-32-random-characters>' \
  uvicorn src.app.web_server:app --host 0.0.0.0 --port 8000
# Then open http://localhost:8000
```

### Dev environment (with volume mounts)

```bash
sudo docker compose -f docker/docker-compose.dev.yml up web_monitor -d
```

### port forwarding
```bash
ssh -i <your-pem> -L 8080:localhost:80 ubuntu@<server-ip> -N
```

# Interactive Brokers (IB) Gateway
To run the headless IB Gateway on a Linux server:

1. **Configure Environment**: Copy `.env.example` to `.env` and fill in your `TWS_USERID`, `TWS_PASSWORD`, and other IB settings.
2. **Start the Gateway**:
   *   **Integrated with Dev Environment**:
       ```bash
       docker compose -f docker/docker-compose.dev.yml up ib-gateway -d
       ```
       To run IB Gateway and the ZeroMQ proxy together:
       ```bash
       docker compose -f docker/docker-compose.dev.yml up ib-gateway ib-proxy -d --build
       ```
   *   **Standalone**:
       ```bash
       docker compose -f docker/docker-compose.ib.yml up -d
       ```
3. **Access VNC (Optional)**: If you need to see the Gateway UI, connect via VNC to port `5900` (default) using the password set in `VNC_SERVER_PASSWORD`.
4. **IB Proxy ZMQ Ports**: Configure the engine with `ZMQ_HOST=127.0.0.1`, `ZMQ_PORT=5555`, and `ZMQ_REP_PORT=5556` when using the local Docker proxy.

# Run strategy engines with systemd

Each deployed strategy should have its own project root on the server, for
example `/home/ubuntu/code/coil-strategy`. The systemd instance name maps to an
environment file under `/etc/trading-engine`, and that file points systemd to
the strategy's project root:

```text
trading-engine@coil-strategy.service -> /etc/trading-engine/coil-strategy.env -> /home/ubuntu/code/coil-strategy/config.ini
trading-engine@gc-strategy.service   -> /etc/trading-engine/gc-strategy.env   -> /home/ubuntu/code/gc-strategy/config.ini
```

The engine can also be started manually with the same configuration:

```bash
uv run python run_engine.py --config config.ini
```

### Run the ATP engine with Docker Compose

The trading engine has a separate Compose file so a normal frontend/backend
startup cannot accidentally start a live strategy. Start `atp-proxy` first,
then run:

```bash
docker compose -f docker-compose.engine.yml up --build
```

The engine container reads the project `.env` and `config.ini`. Compose
overrides `ATP_PROXY_HOST` with `host.docker.internal` because the separately
started ATP Proxy publishes ports `5585` and `5586` on the Docker host.
Strategy positions and logs remain on the host through the `./output` and
`./logs` bind mounts.

Useful lifecycle commands:

```bash
# Follow an engine already started in the background
docker compose -f docker-compose.engine.yml logs -f engine

# Stop the engine cleanly (SIGTERM, with a 30-second grace period)
docker compose -f docker-compose.engine.yml stop engine

# Remove its stopped container
docker compose -f docker-compose.engine.yml rm -f engine
```

## Complete `.env` template

Copy `.env.example` to `.env` and keep only the gateways you use enabled. This
is the full runtime template read by `run_engine.py`, gateway code, logging,
tests, and the Docker helper files:

```env
# Logging
LOG_LEVEL=INFO
LOG_BACKUP_COUNT=30

# Docker/web helpers
BACKEND_PORT=8000
BACKEND_HOST=backend
MONITOR_AUTH_USER=admin
MONITOR_AUTH_PASSWORD=
MONITOR_SESSION_SECRET=
MONITOR_SESSION_MAX_AGE=604800
MONITOR_PUBLIC_PATH=

# Gateway enable switches
ENABLE_ATP=false
ENABLE_CTP=false
ENABLE_RH_CN=false
ENABLE_RH_GLOBAL=false
ENABLE_IB_PROXY=false
ENABLE_TAP=false
ENABLE_LME=false

# Per-Engine client capability switches. They do not change Proxy login state.
ATP_GATEWAY_ENABLE_MD=true
ATP_GATEWAY_ENABLE_TD=true
CTP_GATEWAY_ENABLE_MD=true
CTP_GATEWAY_ENABLE_TD=true
RH_CN_GATEWAY_ENABLE_MD=true
RH_CN_GATEWAY_ENABLE_TD=true
RH_GLOBAL_GATEWAY_ENABLE_MD=true
RH_GLOBAL_GATEWAY_ENABLE_TD=true
IB_PROXY_GATEWAY_ENABLE_MD=true
IB_PROXY_GATEWAY_ENABLE_TD=true
TAP_GATEWAY_ENABLE_MD=true
TAP_GATEWAY_ENABLE_TD=true
LME_GATEWAY_ENABLE_MD=true
LME_GATEWAY_ENABLE_TD=false

# Gateway reconnect policy
# 0 disables retry, positive values retry that many times, -1 retries forever.
# When a gateway exhausts retries, run_engine.py exits non-zero so systemd OnFailure can notify.
GATEWAY_RECONNECT_MAX_ATTEMPTS=5
GATEWAY_RECONNECT_INITIAL_DELAY_SECONDS=2
GATEWAY_RECONNECT_MAX_DELAY_SECONDS=60
ATP_RECONNECT_MAX_ATTEMPTS=5
CTP_RECONNECT_MAX_ATTEMPTS=5
RH_CN_RECONNECT_MAX_ATTEMPTS=5
RH_GLOBAL_RECONNECT_MAX_ATTEMPTS=5
IB_PROXY_RECONNECT_MAX_ATTEMPTS=5
TAP_RECONNECT_MAX_ATTEMPTS=5
LME_RECONNECT_MAX_ATTEMPTS=5

# Standalone CTP Proxy gateway
# CTP credentials and native SDK are configured only in the ctp-proxy service.
CTP_PROXY_HOST=127.0.0.1
CTP_PROXY_PUB_PORT=5565
CTP_PROXY_REP_PORT=5566
CTP_PROXY_CLIENT_ID=multi-market-engine
# Static identity shared by all CTP orders from this engine process.
CTP_PROXY_STRATEGY_ID=default
CTP_PROXY_COMMAND_TIMEOUT_MS=10000
CTP_PROXY_HEARTBEAT_INTERVAL_SECONDS=10

# Domestic RH Proxy instance
RH_CN_PROXY_HOST=127.0.0.1
RH_CN_PROXY_DOCKER_HOST=host.docker.internal
RH_CN_PROXY_PUB_PORT=5595
RH_CN_PROXY_REP_PORT=5596
RH_CN_PROXY_CLIENT_ID=multi-market-engine
RH_CN_PROXY_STRATEGY_ID=default

# Global RH Proxy instance
RH_GLOBAL_PROXY_HOST=127.0.0.1
RH_GLOBAL_PROXY_DOCKER_HOST=host.docker.internal
RH_GLOBAL_PROXY_PUB_PORT=5605
RH_GLOBAL_PROXY_REP_PORT=5606
RH_GLOBAL_PROXY_CLIENT_ID=multi-market-engine
RH_GLOBAL_PROXY_STRATEGY_ID=default

# ATP Proxy gateway
ATP_PROXY_HOST=127.0.0.1
ATP_PROXY_PUB_PORT=5585
ATP_PROXY_REP_PORT=5586
ATP_PROXY_CLIENT_ID=multi-market-engine
ATP_PROXY_STRATEGY_ID=default
ATP_PROXY_SUBSCRIPTION_STRATEGY_ID=market-data
ATP_PROXY_DEFAULT_EXCHANGE=LME
ATP_PROXY_COMMAND_TIMEOUT_MS=10000
ATP_PROXY_HEARTBEAT_INTERVAL_SECONDS=10
ATP_PROXY_REQUIRE_READY=true

# IB Gateway infrastructure used by the engine repo's Docker dev stack
TWS_USERID=
TWS_PASSWORD=
TRADING_MODE=paper
VNC_SERVER_PASSWORD=vncpassword
IB_PORT=4002
IB_CLIENT_ID=99
VNC_PORT=5900
ZMQ_PUB_PORT=5555

# IB Proxy gateway used by run_engine.py
ZMQ_HOST=127.0.0.1
ZMQ_PORT=5555
ZMQ_REP_PORT=5556
IB_PROXY_CONTRACT_REGISTRY_PATH=data/ib_proxy_contract_registry.json
IB_PROXY_REFRESH_CONTRACTS_ON_START=true
IB_PROXY_TOPIC_MODE=conid
IB_PROXY_HEARTBEAT_INTERVAL_SECONDS=10
IB_PROXY_PING_ON_CONNECT=true

# Standalone TAP Proxy gateway
# TAP credentials and native SDK are configured only in the tap-proxy service.
TAP_PROXY_HOST=127.0.0.1
TAP_PROXY_PUB_PORT=5575
TAP_PROXY_REP_PORT=5576
TAP_PROXY_CLIENT_ID=multi-market-engine
TAP_PROXY_STRATEGY_ID=default
TAP_PROXY_COMMAND_TIMEOUT_MS=10000
TAP_PROXY_HEARTBEAT_INTERVAL_SECONDS=10

# Standalone LME Proxy gateway (market data only)
# PUB is the market-data stream; REP is the command socket used to
# subscribe_market_data / unsubscribe_market_data.
LME_PROXY_HOST=116.239.24.112
LME_PROXY_PUB_PORT=25586
LME_PROXY_REP_PORT=25585
LME_PROXY_CLIENT_ID=multi-market-engine
LME_PROXY_STRATEGY_ID=default
LME_PROXY_COMMAND_TIMEOUT_MS=10000
LME_PROXY_HEARTBEAT_INTERVAL_SECONDS=10

# IB Proxy integration test controls
RUN_IB_PROXY_INTEGRATION=false
RUN_IB_PROXY_ORDER_INTEGRATION=false
IB_PROXY_TEST_ORDER_SYMBOL=
IB_PROXY_TEST_ORDER_SEC_TYPE=STK
IB_PROXY_TEST_ORDER_EXCHANGE=SMART
IB_PROXY_TEST_ORDER_CURRENCY=USD
IB_PROXY_TEST_ORDER_QTY=
IB_PROXY_TEST_ORDER_ACTION=BUY
IB_PROXY_TEST_ORDER_LMT_PRICE=
IB_PROXY_TEST_ORDER_EXPIRY=
```

### TAP startup ping diagnostic

From the engine directory, reproduce the strategy's initial TAP Proxy ping:

```bash
uv run python scripts/tap_ping.py
uv run python scripts/tap_ping.py --host 127.0.0.1 --rep-port 5576 --timeout-ms 10000
```

The script loads the engine `.env` (or `--env-file PATH`); existing environment
variables take precedence, and CLI options override both. It uses
`TAP_PROXY_HOST`, `TAP_PROXY_PUB_PORT`, `TAP_PROXY_REP_PORT`, and
`TAP_PROXY_COMMAND_TIMEOUT_MS`, with the same defaults as the engine. It prints
the ping request, full response and elapsed time, then checks `ready` and
`database_ready`. Exit code is `0` on success, `1` on connection/readiness
failure, or `2` for invalid arguments. It only sends `ping`, without starting
strategies or verifying PUB market-data delivery.


## LME Proxy Gateway

The engine-side `LME` gateway connects to the standalone `lme-proxy` for
market data only. There is no order entry (`td_enabled` is always false).
Enable it with `ENABLE_LME=true`, then bind strategy market-data routes to
`LME` and point `td` at a trading venue such as `TAP`:

```json
{
  "LME:F:NI:3M": {
    "md": {"gateway": "LME", "symbol": "LME:F:NI:3M"},
    "td": {"gateway": "TAP", "symbol": "LME:F:NI:3M"}
  }
}
```

The official nickel 3M outright on the current proxy is TradableInstrumentID
`122864`, published as `LME:F:NI:3M`. Subscribe with the TAP-style symbol.
Do not set `td.gateway` to `LME`; engine startup will reject it because the
proxy cannot trade.

## ATP Proxy Gateway

The engine-side `ATP` gateway connects to the standalone `atp-proxy`; it does
not load the ATP native library or contain ATP account credentials. Enable it
with `ENABLE_ATP=true`, then bind strategy symbols to `ATP`:

```ini
[TestStrategy]
symbols = {
  "NI3M-LME": {
    "md": {"gateway": "ATP", "symbol": "NI3M-LME"},
    "td": {"gateway": "ATP", "symbol": "NI3M-LME"}
  }
}
```

The engine subscribes to ATP market data over PUB `5585` and sends commands
over REP `5586`. `ATP_PROXY_REQUIRE_READY=true` makes startup fail if the
proxy is reachable but its MD/TD sessions are not ready.

Orders include the originating engine strategy name as `strategy_id` and a
generated `client_order_id`; order and trade events retain this identity
through the proxy. ATP orders must use an explicit `OPEN`, `CLOSE`,
`CLOSETODAY`, or `CLOSEYESTERDAY` offset because `atp-proxy` does not accept
`Offset.NONE`.

## Strategy position startup baseline

`output/<strategy_name>/positions.json` is the authoritative strategy-position
snapshot on every Engine start. Operators must update it to the true net
position while order submission is paused and no fills can occur. Startup then
resets each Gateway trade cursor to the Proxy's latest persisted cursor and
activates the strategy. Persisted fills and pending orders are not restored.

`engine_state.sqlite3` stores only per-Gateway trade cursors; it does not store
strategy positions or full trade history. During a running session, only live
fills update the in-memory position and advance the cursor. Startup and reconnect
recovery move the trade cursor forward; they do not replay persisted fills or
restore pending orders. A normal shutdown exports the in-memory net position back
to `positions.json`. After an abnormal exit, or after fills that occurred while
the engine was down, the operator must correct `positions.json` before restarting.

CTP 由独立的 `ctp-proxy` 持有原生 MD/TD 会话和柜台登录信息。引擎通过
REP 发送订阅、查询、下单和撤单命令，通过 SUB 接收行情及异步交易事件。
一个引擎进程使用静态 `CTP_PROXY_STRATEGY_ID` 标识它发出的全部 CTP 订单，
引擎机器无需安装 `openctp-ctp`。

RH 使用同一个 `RhGateway` 实现连接两个独立实例：`RH_CN` 对应内盘账号，
`RH_GLOBAL` 对应外盘账号。它们拥有不同的 Proxy、端口、账户、持仓和路由键，
并可与 CTP 同时启用。策略配置示例：

```ini
[CrossMarketStrategy]
symbols = {
  "sc2610": {
    "md": {"gateway": "RH_CN", "symbol": "sc2610"},
    "td": {"gateway": "RH_CN", "symbol": "sc2610"}
  },
  "BRN2610": {
    "md": {"gateway": "RH_GLOBAL", "symbol": "BRN2610"},
    "td": {"gateway": "RH_GLOBAL", "symbol": "BRN2610"}
  }
}
```

内盘实例保留国内期货今昨仓处理；外盘实例不会自动套用该规则。Engine 启动时
校验 Proxy Ping 返回的实例名，`RH_CN` 误连 `RH_GLOBAL` 会直接启动失败。

同一合约需要使用不同的行情和交易代码时，可以配置统一的策略 symbol、MD
路由和 TD 路由。策略始终使用统一 symbol；Engine 在 Gateway 边界完成双向转换：

```ini
[SilverStrategy]
symbols = {
  "ag2612": {
    "tick_size": 1,
    "md": {"gateway": "CTP", "symbol": "ag2612"},
    "td": {"gateway": "RH_CN", "symbol": "sil21612"}
  }
}
```

`send_order("ag2612", ...)` 会向 `RH_CN` 发送 `sil21612`；融航返回的订单、
成交和持仓在进入策略前会还原为 `ag2612`。`symbols` 只接受上述统一的
MD/TD 路由对象；旧 gateway-list 与逗号格式会在启动时被拒绝。
启动会严格检查缺失字段、无效 tick size、重复统一 symbol、原生 symbol 冲突、
不支持或未启用的 Gateway；错误日志包含策略名、统一 symbol、字段、Gateway 和
原生 symbol，便于直接定位配置项。

TAP 由独立的 `tap-proxy` 持有原生 MD/TD 会话。引擎的 TAP Gateway 通过
REP 发送订阅、查询、下单和撤单命令，通过 SUB 接收行情及异步交易事件，
因此引擎机器无需安装 `vnpy-tap`，也不应保存 TAP 柜台密码。

The systemd installer also supports these one-off override variables when
running `scripts/install_systemd.sh`; they are installer settings rather than
engine runtime settings:

```env
SYSTEMD_UNIT_DIR=/etc/systemd/system
TRADING_ENGINE_ENV_DIR=/etc/trading-engine
SKIP_SYSTEMD_RELOAD=false
```

## Install the trading engine systemd service

An external scheduler owns the trading schedule. The systemd installer
therefore installs only the long-running `trading-engine@.service` template and one
strategy-specific project-root environment.

Copy the installer environment example and configure the deployment:

```bash
uv sync
cp deploy/systemd/trading-engine.service.env.example \
  deploy/systemd/trading-engine.service.env
```

Edit `deploy/systemd/trading-engine.service.env`:

```env
RUN_USER=ubuntu
STRATEGY_NAME=sc-strategy
PROJECT_ROOT=/home/ubuntu/code/sc-strategy
SYSTEMD_UNIT_DIR=/etc/systemd/system
TRADING_ENGINE_ENV_DIR=/etc/trading-engine
SKIP_SYSTEMD_RELOAD=false
SKIP_ROOT_CHECK=false
```

Then install using that file:

```bash
sudo ./scripts/install_systemd.sh \
  deploy/systemd/trading-engine.service.env
```

This creates:

```text
/etc/systemd/system/trading-engine@.service
/etc/trading-engine/sc-strategy.env
```

The resulting service name is:

```text
trading-engine@sc-strategy.service
```

The installer environment example contains every configurable value required
by `install_systemd.sh`:

```text
deploy/systemd/trading-engine.service.env.example
```

`STRATEGY_NAME` may contain letters, numbers, dot, underscore, and dash. Do not
include `trading-engine@` or the `.service` suffix.

The installer reads this file and writes the systemd runtime environment:

```text
/etc/trading-engine/sc-strategy.env
```

That generated file contains `PROJECT_ROOT`. Engine and gateway runtime
settings remain in the strategy project's `.env`, which the service loads when
it starts. If no installer environment path is passed, the script reads the
example file directly.

The installer disables the strategy service's boot enablement so an external
scheduler remains responsible for starting and stopping it.

The service template stored in
`deploy/systemd/trading-engine@.service` is:

```ini
[Unit]
Description=Multi-market trading engine instance %i
Wants=network-online.target
After=network-online.target

[Service]
Type=simple
User=@RUN_USER@
WorkingDirectory=/
EnvironmentFile=@TRADING_ENGINE_ENV_DIR@/%i.env
Environment=PYTHONUNBUFFERED=1
ExecStart=/bin/bash -lc 'cd "$PROJECT_ROOT" || exit 1; set -a; [ ! -f .env ] || . ./.env; set +a; exec ./.venv/bin/python ./run_engine.py --config ./config.ini'
Restart=on-failure
RestartSec=10
KillSignal=SIGTERM
TimeoutStopSec=90

[Install]
WantedBy=multi-user.target
```

`@RUN_USER@` and `@TRADING_ENGINE_ENV_DIR@` are replaced by the installer.
`%i` becomes the supplied strategy name. For `sc-strategy`, systemd loads
`/etc/trading-engine/sc-strategy.env`, changes to its `PROJECT_ROOT`, sources
the project `.env` when present, and runs that project's `config.ini`.

## Manual instance management

```bash
# Start, stop, or restart one strategy engine.
sudo systemctl start trading-engine@sc-strategy.service
sudo systemctl stop trading-engine@sc-strategy.service
sudo systemctl restart trading-engine@sc-strategy.service

# Inspect status and logs.
sudo systemctl status trading-engine@sc-strategy.service
sudo journalctl -u trading-engine@sc-strategy.service -f
```

Do not enable the instance at boot. The external scheduler should call
`systemctl start` and `systemctl stop` according to the strategy schedule and
health state.


### 如果在国内的服务器遇到uv卡住的问题
`UV_DEFAULT_INDEX=https://mirrors.tuna.tsinghua.edu.cn/pypi/web/simple uv run run_engine.py`
