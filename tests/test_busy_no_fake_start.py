#!/usr/bin/env python3
"""tp v3 评审遗留 2 回归：让路时不得打出「⏳ gateway 回合开始」。

旧行为：⏳ 开始日志打在 _gw_turn 之前 → 让路的每轮（每 2s）都产出假
「回合开始」行。新行为：⏳ 行移到拿到锁之后，让路只有节流的 ⏭ 行。
"""
import os
import sys
import json
import threading

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import tether_watcher as tw  # noqa: E402


def main():
    fails = []
    tw._is_gateway_alive = lambda: True
    tw._ensure_gateway_session = lambda *a, **k: None
    tw._maybe_reset_gateway_session = lambda *a, **k: None
    tw._drop_gateway_session = lambda *a, **k: None
    tw._session_for_attempt = lambda mid_key: tw.GATEWAY_SESSION
    tw._tether_get = lambda path: ({"messages": [{
        "id": "busy-test-0001", "sender": "tester (t)",
        "message": "让路测试", "type": "info", "is_reply": False, "ttl": 1}]}, None)
    tw._inbound_ready = lambda mid_key: True
    tw._is_skip_noise = lambda content: False
    tw._handle_file_transfer = lambda *a, **k: False
    tw._should_report = lambda text: False
    tw._auto_reply = lambda *a, **k: None
    tw._ack_incoming = lambda *a, **k: None
    tw._register_inbound_failure = lambda *a, **k: None

    # gateway 忙：_gw_turn 直接返回 BUSY
    real_gw_turn = tw._gw_turn
    real_log = tw.log
    tw._gw_turn = lambda run_once, blocking=True: tw._GW_TURN_BUSY
    LOG_LINES = []
    tw.log = LOG_LINES.append

    tw.process_messages()
    tw._gw_turn = real_gw_turn
    tw.log = real_log

    starts = [l for l in LOG_LINES if "回合开始" in l]
    if starts:
        fails.append(f"让路轮产出了假的回合开始日志: {starts}")
    busy = [l for l in LOG_LINES if "本轮让路" in l]
    if not busy:
        fails.append("让路路径没走到（测试无效）")

    if fails:
        for f in fails:
            print("FAIL:", f)
        sys.exit(1)
    print("PASS")


if __name__ == "__main__":
    main()
