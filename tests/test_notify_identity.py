#!/usr/bin/env python3
"""tp v2 评审点 2 回归：E3 主人通知头不得硬编码机器名。

tether_watcher.py 两端共用——[mac-watcher] 硬编码会让 tp 的告警自称 mac。
通知头必须用本机 hostname（或 nick）动态生成。
"""
import os
import sys
import inspect

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import tether_watcher as tw  # noqa: E402


def main():
    fails = []
    src_auto = inspect.getsource(tw._auto_reply)
    if "[mac-watcher]" in src_auto or "[tp-watcher]" in src_auto:
        fails.append("E3 告警头仍是硬编码机器名（应为动态身份）")
    if "_LOCAL_WATCHER_TAG" not in src_auto:
        fails.append("E3 告警头未引用 _LOCAL_WATCHER_TAG")
    # 常量必须包含本机 hostname
    import socket
    if socket.gethostname() not in tw._LOCAL_WATCHER_TAG:
        fails.append(f"_LOCAL_WATCHER_TAG 不含本机 hostname: {tw._LOCAL_WATCHER_TAG!r}")

    if fails:
        for f in fails:
            print("FAIL:", f)
        sys.exit(1)
    print("PASS")


if __name__ == "__main__":
    main()
