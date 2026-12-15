#!/usr/bin/env python3
"""tp v2 评审次要项回归：handoff worker 守卫必须在删文件之前。

旧行为：先删 HANDOFF_FILE 再判 worker guard → worker 运行期间新到 handoff
被静默丢弃（靠 _recover_next_handoff 兜底延迟恢复，日志看不出）。
新行为：guard 在删文件之前 return → 新 handoff 文件留在原地，worker 结束后
下一轮正常处理。
"""
import os
import sys
import json
import time
import threading

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import tether_watcher as tw  # noqa: E402


def main():
    fails = []
    tw._is_gateway_alive = lambda: True
    tw._ensure_gateway_session = lambda *a, **k: None
    tw._maybe_reset_gateway_session = lambda *a, **k: None
    tw.HANDOFF_FILE = "/tmp/test_handoff_guard.json"
    tw._fetch_message_text = lambda mid: None
    tw._write_handoff_result = lambda *a, **k: None
    tw._ack_handoff = lambda *a, **k: None
    tw._recover_next_handoff = lambda *a, **k: None
    tw._auto_reply = lambda *a, **k: None
    tw._should_report = lambda text: False
    # gateway 调用挂住 0.5s，模拟 worker 在跑
    release = threading.Event()

    def fake_gw_turn(run_once, blocking=True):
        release.wait(2.0)
        return ("fake-out", None)
    tw._gw_turn = fake_gw_turn

    with open(tw.HANDOFF_FILE, "w") as f:
        json.dump({"msg_id": "guard-test-1", "sender": "t (t)", "summary": "第一个 handoff"}, f)

    # 模拟 worker 已在跑
    tw._HANDOFF_WORKER_RUNNING.set()
    tw.process_handoffs()
    exists = os.path.isfile(tw.HANDOFF_FILE)
    tw._HANDOFF_WORKER_RUNNING.clear()
    release.set()
    if not exists:
        fails.append("worker 运行期间到达的 handoff 文件被删除（守卫应在删文件之前）")
    # guard 放开后同一文件应能正常处理（并删除）
    tw._gw_turn = lambda run_once, blocking=True: ("fake-out", None)
    tw.process_handoffs()
    if os.path.isfile(tw.HANDOFF_FILE):
        fails.append("guard 放开后 handoff 未被处理（文件残留）")

    if fails:
        for f in fails:
            print("FAIL:", f)
        sys.exit(1)
    print("PASS")


if __name__ == "__main__":
    main()
