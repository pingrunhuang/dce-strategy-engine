#!/usr/bin/env python3
"""End-to-end check of IB trader-session hard-stop.

Runs the real ibkr-proxy process from pingrunhuang/ibkr-proxy PR #1 with the
IB client replaced by a fake connection, and the real ``run_engine.py``
process pointed at that proxy's ZMQ PUB/REP sockets.

The harness does not change product code. A temporary sitecustomize probe,
loaded only into the engine process, calls ``send_order`` after a real halt
so the run records whether a further order is refused.
"""

from __future__ import annotations

import argparse
import json
import os
import signal
import socket
import subprocess
import sys
import textwrap
import time
from pathlib import Path


PROXY_REPO = "https://github.com/pingrunhuang/ibkr-proxy.git"
PROXY_BRANCH = "cursor/ib-trader-status-events-d6b0"
ENGINE_ROOT = Path(__file__).resolve().parents[1]

PROBE_SOURCE = textwrap.dedent(
    """\
    import os

    if os.environ.get("HARNESS_PROBE_ORDERS") == "1":
        from src.engine import TradingEngine
        from src.models import Direction, Offset

        _orig_halt = TradingEngine.halt_trader_session

        def _halt_and_probe(self, gateway_name, reason):
            _orig_halt(self, gateway_name, reason)
            states = {
                name: bool(strategy.active)
                for name, strategy in self.strategy_manager.strategies.items()
            }
            self.logger.error(
                "[harness-probe] strategy_active_after_halt=%s" % (states,)
            )
            result = self.send_order(
                "AAPL",
                1.0,
                1,
                Direction.BUY,
                Offset.NONE,
                "IB_PROXY",
                "TestStrategy",
            )
            self.logger.error(
                "[harness-probe] post-halt send_order returned %r" % (result,)
            )

        TradingEngine.halt_trader_session = _halt_and_probe
    """
)


def ensure_proxy_checkout(root: Path) -> Path:
    marker = root / "src" / "proxy.py"
    if marker.is_file():
        return root
    root.parent.mkdir(parents=True, exist_ok=True)
    subprocess.run(
        [
            "git",
            "clone",
            "--branch",
            PROXY_BRANCH,
            "--depth",
            "1",
            PROXY_REPO,
            str(root),
        ],
        check=True,
    )
    return root


def serve_proxy(proxy_root: Path, pub_port: int, rep_port: int, control_port: int) -> None:
    """Run the real IBProxy event loop with a drivable fake IB client."""
    sys.path.insert(0, str(proxy_root / "src"))
    from ib_async import Event
    import proxy as proxy_mod

    class FakeIB:
        """Stand-in for ib_async.IB. Events are the real ib_async.Event type."""

        def __init__(self) -> None:
            self.disconnectedEvent = Event("disconnectedEvent")
            self.errorEvent = Event("errorEvent")
            self.pendingTickersEvent = Event("pendingTickersEvent")
            self.accountValueEvent = Event("accountValueEvent")
            self.positionEvent = Event("positionEvent")
            self.openOrderEvent = Event("openOrderEvent")
            self.orderStatusEvent = Event("orderStatusEvent")
            self.execDetailsEvent = Event("execDetailsEvent")
            self.pnlEvent = Event("pnlEvent")
            self.wrapper = type("Wrapper", (), {"positionEnd": lambda self: None})()
            self._connected = False
            self.place_order_count = 0

        def isConnected(self) -> bool:
            return self._connected

        async def connectAsync(self, host, port, clientId=1, timeout=15):
            del host, port, clientId, timeout
            self._connected = True

        def disconnect(self) -> None:
            self._connected = False
            self.disconnectedEvent.emit()

        def positions(self):
            return []

        def accountValues(self):
            return []

        def trades(self):
            return []

        def inject_socket_disconnect(self) -> None:
            self._connected = False
            self.disconnectedEvent.emit()

        def inject_error(self, code: int, message: str) -> None:
            self.errorEvent.emit(-1, code, message, None)

    proxy_mod.IB = FakeIB
    proxy = proxy_mod.IBProxy(
        zmq_port=pub_port,
        zmq_rep_port=rep_port,
        ownership_db_path=os.environ.get("IB_OWNERSHIP_DB", ":memory:"),
        enable_md=True,
    )
    published: list[dict] = []
    original_publish = proxy.publish

    async def recording_publish(topic, data):
        if topic == "status.IB":
            published.append({"topic": topic, "data": data})
            print(
                "PUBLISHED "
                + json.dumps({"topic": topic, "data": data}, default=str),
                flush=True,
            )
        await original_publish(topic, data)

    proxy.publish = recording_publish
    original_place = proxy._place_order_from_request

    def recording_place(req):
        proxy.ib.place_order_count += 1
        print(f"PLACE_ORDER count={proxy.ib.place_order_count}", flush=True)
        return original_place(req)

    proxy._place_order_from_request = recording_place

    import asyncio

    async def handle_control(reader, writer):
        raw = await reader.readline()
        command = raw.decode().strip()
        reply = "ok"
        try:
            if command == "disconnect":
                proxy.ib.inject_socket_disconnect()
            elif command.startswith("error "):
                code_text, _, message = command[6:].partition(" ")
                proxy.ib.inject_error(int(code_text), message or f"IB error {code_text}")
            elif command == "statuses":
                reply = json.dumps(published, default=str)
            elif command == "state":
                reply = json.dumps(
                    {
                        "ib_connected": proxy.ib.isConnected(),
                        "closing": proxy._closing,
                        "place_order_count": proxy.ib.place_order_count,
                    }
                )
            elif command == "stop":
                proxy.stop()
                reply = "stopping"
            else:
                reply = f"unknown {command}"
        except Exception as exc:
            reply = f"error {exc}"
        writer.write((reply + "\n").encode())
        await writer.drain()
        writer.close()
        if command == "stop":
            await asyncio.sleep(0.2)
            os._exit(0)

    async def amain():
        await proxy.connect()
        server = await asyncio.start_server(
            handle_control,
            "127.0.0.1",
            control_port,
        )
        print(f"CONTROL_READY {control_port}", flush=True)
        async with server:
            await proxy.run_forever()

    asyncio.run(amain())


def control(port: int, command: str, timeout: float = 5.0) -> str:
    with socket.create_connection(("127.0.0.1", port), timeout=timeout) as sock:
        sock.settimeout(timeout)
        sock.sendall((command + "\n").encode())
        chunks = []
        while True:
            try:
                data = sock.recv(65536)
            except socket.timeout:
                break
            if not data:
                break
            chunks.append(data)
            if b"\n" in data:
                break
    return b"".join(chunks).decode(errors="replace").strip()


def terminate(process: subprocess.Popen | None) -> None:
    if process is None or process.poll() is not None:
        return
    os.killpg(process.pid, signal.SIGTERM)
    try:
        process.wait(timeout=3)
    except subprocess.TimeoutExpired:
        os.killpg(process.pid, signal.SIGKILL)
        process.wait(timeout=3)


def start_proxy(proxy_root: Path, pub_port: int, rep_port: int, control_port: int, log_path: Path):
    log_file = log_path.open("w", encoding="utf-8")
    env = os.environ.copy()
    env["PYTHONUNBUFFERED"] = "1"
    env["IB_OWNERSHIP_DB"] = str(log_path.with_suffix(".sqlite"))
    process = subprocess.Popen(
        [
            sys.executable,
            str(Path(__file__).resolve()),
            "--serve-proxy",
            "--proxy-root",
            str(proxy_root),
            "--pub-port",
            str(pub_port),
            "--rep-port",
            str(rep_port),
            "--control-port",
            str(control_port),
        ],
        cwd=str(ENGINE_ROOT),
        env=env,
        stdout=log_file,
        stderr=subprocess.STDOUT,
        start_new_session=True,
        text=True,
    )
    deadline = time.time() + 20
    while time.time() < deadline:
        if process.poll() is not None:
            log_file.flush()
            raise RuntimeError(
                f"proxy exited early code={process.returncode} log={log_path.read_text()}"
            )
        text = log_path.read_text(encoding="utf-8", errors="replace")
        if "CONTROL_READY" in text:
            return process, log_file
        time.sleep(0.1)
    terminate(process)
    raise RuntimeError(f"proxy did not become ready: {log_path.read_text()}")


def write_engine_config(path: Path) -> None:
    path.write_text(
        textwrap.dedent(
            """\
            [TestStrategy]
            symbols = {"AAPL": {"md": {"gateway": "IB_PROXY", "symbol": "AAPL"}, "td": {"gateway": "IB_PROXY", "symbol": "AAPL"}}}
            """
        ),
        encoding="utf-8",
    )


def start_engine(config_path: Path, pub_port: int, rep_port: int, log_path: Path, probe: bool):
    probe_dir = log_path.parent / "probe"
    probe_dir.mkdir(parents=True, exist_ok=True)
    (probe_dir / "sitecustomize.py").write_text(PROBE_SOURCE, encoding="utf-8")
    log_file = log_path.open("w", encoding="utf-8")
    env = os.environ.copy()
    env.update(
        {
            "PYTHONUNBUFFERED": "1",
            "PYTHONPATH": f"{probe_dir}{os.pathsep}{ENGINE_ROOT}",
            "HARNESS_PROBE_ORDERS": "1" if probe else "0",
            "ENABLE_ATP": "false",
            "ENABLE_CTP": "false",
            "ENABLE_RH_CN": "false",
            "ENABLE_RH_GLOBAL": "false",
            "ENABLE_TAP": "false",
            "ENABLE_LME": "false",
            "ENABLE_IB_PROXY": "true",
            "ZMQ_HOST": "127.0.0.1",
            "ZMQ_PORT": str(pub_port),
            "ZMQ_REP_PORT": str(rep_port),
            "IB_PROXY_REFRESH_CONTRACTS_ON_START": "false",
            "IB_PROXY_HEARTBEAT_INTERVAL_SECONDS": "60",
            "IB_PROXY_GATEWAY_ENABLE_MD": "true",
            "IB_PROXY_GATEWAY_ENABLE_TD": "true",
            "LOG_LEVEL": "INFO",
        }
    )
    process = subprocess.Popen(
        [sys.executable, "-u", str(ENGINE_ROOT / "run_engine.py"), "--config", str(config_path)],
        cwd=str(ENGINE_ROOT),
        env=env,
        stdout=log_file,
        stderr=subprocess.STDOUT,
        start_new_session=True,
        text=True,
    )
    return process, log_file


def wait_until(predicate, timeout: float, interval: float = 0.1) -> bool:
    deadline = time.time() + timeout
    while time.time() < deadline:
        if predicate():
            return True
        time.sleep(interval)
    return False


def log_text(path: Path) -> str:
    return path.read_text(encoding="utf-8", errors="replace")


def interesting_lines(text: str, needles: tuple[str, ...]) -> list[str]:
    lines = []
    for line in text.splitlines():
        if any(needle in line for needle in needles):
            lines.append(line)
    return lines


ENGINE_NEEDLES = (
    "交易引擎已启动",
    "TestStrategy",
    "Trader session not ready",
    "FATAL trader session halt",
    "cancelling pending gateway reconnect",
    "send_order refused",
    "harness-probe",
    "致命错误退出",
    "正在停止交易引擎",
    "引擎已停止",
    "Ignoring status after trader session halt",
    "MD_DISCONNECTED",
    "IB status topic",
    "Failed",
    "错误",
    "startup",
)
PROXY_NEEDLES = (
    "PUBLISHED",
    "CONTROL_READY",
    "planned proxy shutdown",
    "Proxy stopped",
    "PLACE_ORDER",
    "TD_DISCONNECTED",
    "TD_LOGIN_FAILED",
    "Reconnected",
    "Successfully connected",
    "Error",
)


class Scenario:
    def __init__(self, name: str):
        self.name = name
        self.passed = False
        self.detail = ""
        self.engine_lines: list[str] = []
        self.proxy_lines: list[str] = []
        self.returncode: int | None = None


def run_scenario(proxy_root: Path, work: Path, index: int, name: str, action) -> Scenario:
    scenario = Scenario(name)
    pub_port = 18000 + index * 10
    rep_port = pub_port + 1
    control_port = pub_port + 2
    proxy_log = work / f"{index}-{name}-proxy.log"
    engine_log = work / f"{index}-{name}-engine.log"
    config_path = work / f"{index}-{name}.ini"
    write_engine_config(config_path)
    proxy_proc = None
    proxy_handle = None
    engine_proc = None
    engine_handle = None
    try:
        proxy_proc, proxy_handle = start_proxy(
            proxy_root, pub_port, rep_port, control_port, proxy_log
        )
        engine_proc, engine_handle = start_engine(
            config_path,
            pub_port,
            rep_port,
            engine_log,
            probe=name != "market_data_2103" and name != "planned_proxy_stop",
        )
        ready = wait_until(
            lambda: "交易引擎已启动" in log_text(engine_log)
            and "Started tick validation" in log_text(engine_log),
            timeout=40,
        )
        if not ready:
            scenario.detail = "engine did not become ready"
            return scenario
        time.sleep(0.8)
        scenario.passed, scenario.detail = action(
            control_port, engine_proc, engine_log, proxy_log
        )
        scenario.returncode = engine_proc.poll()
    except Exception as exc:
        scenario.detail = f"harness error: {exc}"
    finally:
        terminate(engine_proc)
        terminate(proxy_proc)
        for handle in (engine_handle, proxy_handle):
            if handle is not None:
                handle.close()
        scenario.engine_lines = interesting_lines(log_text(engine_log), ENGINE_NEEDLES)
        scenario.proxy_lines = interesting_lines(log_text(proxy_log), PROXY_NEEDLES)
    return scenario


def halted(engine_log: Path) -> bool:
    text = log_text(engine_log)
    return "FATAL trader session halt" in text and "TD_" in text


def process_failed(process: subprocess.Popen) -> bool:
    code = process.poll()
    return code not in (None, 0)


def scenario_normal(control_port, engine_proc, engine_log, proxy_log):
    del control_port
    time.sleep(1.5)
    text = log_text(engine_log)
    proxy_text = log_text(proxy_log)
    if engine_proc.poll() is not None:
        return False, f"engine exited during normal connect code={engine_proc.returncode}"
    if "FATAL trader session halt" in text:
        return False, "engine halted during normal connect"
    if "Successfully connected to IB Gateway." not in proxy_text:
        return False, "proxy did not publish the connected status"
    connected = [
        line
        for line in proxy_text.splitlines()
        if "PUBLISHED" in line and "Successfully connected" in line
    ]
    if not connected or '"status"' in connected[0]:
        return False, f"connect notice should omit status: {connected}"
    return True, "engine still running; connect notice has no status field"


def scenario_socket_disconnect(control_port, engine_proc, engine_log, proxy_log):
    control(control_port, "disconnect")
    exited = wait_until(lambda: process_failed(engine_proc) and halted(engine_log), 15)
    text = log_text(engine_log)
    if not exited:
        return False, f"engine did not halt after socket disconnect code={engine_proc.poll()}"
    if "strategy_active_after_halt={'TestStrategy': False}" not in text:
        return False, "strategy was not stopped"
    if "post-halt send_order returned ''" not in text or "send_order refused" not in text:
        return False, "post-halt order was not refused"
    if "PLACE_ORDER" in log_text(proxy_log):
        return False, "proxy accepted a place_order after the halt"
    code = engine_proc.poll()
    if code not in (-1, 255):
        return False, f"unexpected process status {code}"
    return True, f"halted, strategy stopped, order refused, process status {code}"


def scenario_error_1100(control_port, engine_proc, engine_log, proxy_log):
    control(
        control_port,
        "error 1100 Connectivity between IB and TWS has been lost",
    )
    state = json.loads(control(control_port, "state"))
    exited = wait_until(lambda: process_failed(engine_proc) and halted(engine_log), 15)
    text = log_text(engine_log)
    if not state.get("ib_connected"):
        return False, f"1100 closed the fake socket: {state}"
    if not exited:
        return False, f"engine did not halt on 1100 code={engine_proc.poll()}"
    if "Connectivity between IB and TWS has been lost" not in text:
        return False, "halt reason missing 1100 text"
    if "post-halt send_order returned ''" not in text:
        return False, "post-halt order was not refused"
    if "PLACE_ORDER" in log_text(proxy_log):
        return False, "proxy accepted a place_order"
    return True, f"1100 with socket up halted the engine, process status {engine_proc.poll()}"


def scenario_error_2103(control_port, engine_proc, engine_log, proxy_log):
    control(control_port, "error 2103 Market data farm connection is broken")
    seen = wait_until(
        lambda: "MD_DISCONNECTED" in log_text(proxy_log)
        or "Market data farm connection is broken" in log_text(engine_log),
        10,
    )
    time.sleep(1.5)
    text = log_text(engine_log)
    if not seen:
        return False, "2103 status was not published"
    if engine_proc.poll() is not None:
        return False, f"engine exited after 2103 code={engine_proc.returncode}"
    if "FATAL trader session halt" in text or "Trader session not ready" in text:
        return False, "market-data farm break hard-stopped the engine"
    return True, "2103 published MD_DISCONNECTED and the engine kept running"


def scenario_halt_then_1102(control_port, engine_proc, engine_log, proxy_log):
    control(
        control_port,
        "error 1100 Connectivity between IB and TWS has been lost",
    )
    saw_halt = wait_until(lambda: halted(engine_log), 15)
    if not saw_halt:
        return False, "precondition halt did not happen"
    control(control_port, "error 1102 Connectivity between IB and TWS has been restored")
    time.sleep(2.5)
    text = log_text(engine_log)
    proxy_text = log_text(proxy_log)
    if engine_proc.poll() in (None, 0):
        return False, f"engine resumed or stayed up after 1102 code={engine_proc.poll()}"
    if "FATAL trader session halt" not in text:
        return False, "original halt disappeared"
    restored = [
        line
        for line in proxy_text.splitlines()
        if "PUBLISHED" in line and "restored" in line
    ]
    if not restored:
        return False, "1102 notice was not published"
    if '"status"' in restored[0]:
        return False, f"1102 notice should omit status: {restored[0]}"
    if "Started tick validation" in text.split("FATAL trader session halt", 1)[-1]:
        return False, "strategy restarted after 1102"
    return True, f"1102 omitted status and the engine stayed halted ({engine_proc.poll()})"


def scenario_planned_stop(control_port, engine_proc, engine_log, proxy_log):
    try:
        control(control_port, "stop", timeout=2)
    except OSError:
        pass
    time.sleep(2.0)
    text = log_text(engine_log)
    proxy_text = log_text(proxy_log)
    if engine_proc.poll() is not None:
        return False, f"engine exited after planned proxy stop code={engine_proc.returncode}"
    if "FATAL trader session halt" in text or "Trader session not ready" in text:
        return False, "planned proxy stop hard-stopped the engine"
    if "TD_DISCONNECTED" in proxy_text or "TD_LOGIN_FAILED" in proxy_text:
        return False, "planned stop published a hard-stop status"
    if "not publishing a hard-stop status" not in proxy_text and "Proxy stopped" not in proxy_text:
        return False, "proxy stop did not log the planned-shutdown guard"
    return True, "planned stop published no TD_* status and the engine kept running"


SCENARIOS = (
    ("normal_connect", scenario_normal),
    ("api_socket_disconnect", scenario_socket_disconnect),
    ("error_1100_socket_up", scenario_error_1100),
    ("market_data_2103", scenario_error_2103),
    ("halt_then_1102", scenario_halt_then_1102),
    ("planned_proxy_stop", scenario_planned_stop),
)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--serve-proxy", action="store_true")
    parser.add_argument("--proxy-root", type=Path, default=Path("/tmp/ibkr-proxy"))
    parser.add_argument("--pub-port", type=int, default=15555)
    parser.add_argument("--rep-port", type=int, default=15556)
    parser.add_argument("--control-port", type=int, default=15557)
    parser.add_argument("--work-dir", type=Path, default=Path("/tmp/ib-trader-session-e2e"))
    args = parser.parse_args(argv)

    proxy_root = ensure_proxy_checkout(args.proxy_root)
    if args.serve_proxy:
        serve_proxy(proxy_root, args.pub_port, args.rep_port, args.control_port)
        return 0

    args.work_dir.mkdir(parents=True, exist_ok=True)
    results = []
    failed = 0
    for index, (name, action) in enumerate(SCENARIOS, start=1):
        print(f"\n=== {index}. {name} ===", flush=True)
        scenario = run_scenario(proxy_root, args.work_dir, index, name, action)
        status = "PASS" if scenario.passed else "FAIL"
        if not scenario.passed:
            failed += 1
        print(f"{status}: {scenario.detail} (engine_status={scenario.returncode})")
        print("-- engine --")
        print("\n".join(scenario.engine_lines) or "(no matching engine lines)")
        print("-- proxy --")
        print("\n".join(scenario.proxy_lines) or "(no matching proxy lines)")
        results.append(
            {
                "name": name,
                "passed": scenario.passed,
                "detail": scenario.detail,
                "returncode": scenario.returncode,
                "engine_lines": scenario.engine_lines,
                "proxy_lines": scenario.proxy_lines,
            }
        )
    summary_path = args.work_dir / "summary.json"
    summary_path.write_text(json.dumps(results, indent=2), encoding="utf-8")
    print(f"\nsummary {summary_path}")
    print(f"{len(results) - failed} passed, {failed} failed")
    return 1 if failed else 0


if __name__ == "__main__":
    raise SystemExit(main())
