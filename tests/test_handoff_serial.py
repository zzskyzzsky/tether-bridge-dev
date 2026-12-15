#!/usr/bin/env python3
"""E1 回归：handoff 回合在飞期间，process_messages 不得并发发起第二个 /chat。

走真实入口接线（评审 v0.1 意见：不能只测锁本身）：
- 假 gateway 是慢端点（0.3s），记录每个请求的 kind 与起止时间；
- 主线程调 process_handoffs()（内部起 worker 线程跑 handoff 回合）；
- 另一线程立刻调 process_messages()（消息由 _tether_get stub 注入）。
断言：
  1. info 回合在 handoff 结束前发起 → 并发入队复现（旧代码缺陷）；
  2. info 发起请求却几乎没等 → 未串行化；
  3. 线程堆积。
"""
import os
import sys
import json
import time
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import tether_watcher as tw  # noqa: E402

EVENTS = []          # [(kind, phase, ts)] kind in {info, handoff}, phase in {start, end}
_LOCK = threading.Lock()


class FakeGateway(BaseHTTPRequestHandler):
    def log_message(self, *a):  # 静默
        pass

    def do_POST(self):
        ln = int(self.headers.get("Content-Length", 0))
        body = json.loads(self.rfile.read(ln).decode())
        kind = "handoff" if "[Tether 任务 type=handoff]" in body.get("message", "") else "info"
        with _LOCK:
            EVENTS.append((kind, "start", time.time()))
        time.sleep(0.3)  # 模拟回合耗时
        resp = {"message": {"content": "fake-reply-for-" + kind}}
        data = json.dumps(resp).encode()
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)
        with _LOCK:
            EVENTS.append((kind, "end", time.time()))


def main():
    fails = []
    srv = ThreadingHTTPServer(("127.0.0.1", 0), FakeGateway)
    port = srv.server_address[1]
    threading.Thread(target=srv.serve_forever, daemon=True).start()

    # 指向假 gateway
    tw.GATEWAY_URL = f"http://127.0.0.1:{port}"
    # 消掉 alive 探测 / 会话管理副作用
    tw._is_gateway_alive = lambda: True
    tw._ensure_gateway_session = lambda *a, **k: None
    tw._maybe_reset_gateway_session = lambda *a, **k: None
    tw._drop_gateway_session = lambda *a, **k: None
    tw._session_for_attempt = lambda mid_key: tw.GATEWAY_SESSION

    # 注入一条假 info 消息（process_messages 走 _tether_get 拉取）
    tw._tether_get = lambda path: ({"messages": [{
        "id": "test-info-0001", "sender": "tester (t)",
        "message": "info 测试消息", "type": "info", "is_reply": False,
        "ttl": 1}]}, None)
    # 消掉入站退避/跳过判定与 db 依赖
    tw._inbound_ready = lambda mid_key: True
    tw._should_log_skip = lambda key: False
    tw._is_skip_noise = lambda content: False
    tw._handle_file_transfer = lambda *a, **k: False
    tw._should_report = lambda text: False
    tw._auto_reply = lambda *a, **k: None
    tw._ack_incoming = lambda *a, **k: None
    tw._register_inbound_failure = lambda *a, **k: None

    # 消掉 handoff 依赖
    tw.HANDOFF_FILE = "/tmp/test_handoff_serial.json"
    with open(tw.HANDOFF_FILE, "w") as f:
        json.dump({"msg_id": "test-handoff-1", "sender": "tester (t)",
                   "summary": "测试 handoff", "timestamp": "now"}, f)
    tw._fetch_message_text = lambda mid: None
    tw._write_handoff_result = lambda *a, **k: None
    tw._ack_handoff = lambda *a, **k: None
    tw._recover_next_handoff = lambda *a, **k: None

    # 主线程跑 process_handoffs（其内部起 worker 线程），随后立刻并行跑 process_messages
    t_info_start = []

    def run_info():
        time.sleep(0.05)  # 确保 handoff worker 先持锁
        t_info_start.append(time.time())
        tw.process_messages()

    th = threading.Thread(target=run_info)
    th.start()
    tw.process_handoffs()   # 返回即 worker 已启动（worker 是异步的，不阻塞）
    th.join()

    # 等待 handoff 回合完成（worker 异步 + urllib 可能走代理慢连接），
    # 轮询最多 5s，避免主线程在事件落账前就读 EVENTS 的竞态
    deadline = time.time() + 5.0
    while time.time() < deadline:
        with _LOCK:
            done = any(kind == "handoff" and phase == "end" for kind, phase, _ in EVENTS)
        if done:
            break
        time.sleep(0.05)

    starts, ends = {}, {}
    with _LOCK:
        for kind, phase, ts in EVENTS:
            (starts if phase == "start" else ends)[kind] = ts

    if "handoff" not in starts:
        fails.append("handoff 回合根本没发到假 gateway")
    if "handoff" in ends and "info" in starts and starts["info"] < ends["handoff"]:
        fails.append(f"info 回合 ({starts['info']:.3f}) 在 handoff 结束 "
                     f"({ends['handoff']:.3f}) 之前发起 → 并发入队复现")
    if "info" in starts:
        info_waited = starts["info"] - t_info_start[0]
        if info_waited < 0.25:
            # info 要么在 handoff 结束后才开始（等了 ~0.25s），要么本轮跳过（无请求）。
            # 发起了请求却几乎没等 → 说明没走互斥（旧代码并发）。
            fails.append(f"info 发起请求但只等了 {info_waited:.3f}s → 未串行化")
    # else: info 本轮被跳过（非阻塞让路）也是合法结果，无需断言请求时间
    # 线程堆积检查：处理后活跃线程数应回落
    time.sleep(0.4)
    if threading.active_count() > 3:  # main + (可能的 worker 残留) + srv
        fails.append(f"线程疑似堆积: active={threading.active_count()}")

    srv.shutdown()
    if fails:
        for f_ in fails:
            print("FAIL:", f_)
        sys.exit(1)
    print("PASS")


if __name__ == "__main__":
    main()
