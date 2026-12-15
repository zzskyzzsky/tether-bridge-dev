#!/usr/bin/env python3
"""E2 回归：prompt 必须携带消息类型与级别声明；auto-reply 文本必须自报身份。

v0.2：断言对象是模块级常量（单一事实源），prompt 构造处只查「引用了常量」，
杜绝 needle 与实现字符串漂移（评审必改项 1）。
"""
import os
import sys
import inspect

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import tether_watcher as tw  # noqa: E402


def main():
    fails = []

    # 1) 常量本身必须存在且含关键语义
    for needle in ("type=info", "不构成任务指令", "以 handoff 为准", "向上回抛"):
        if needle not in tw._INFO_PROMPT_DECL:
            fails.append(f"_INFO_PROMPT_DECL 缺少: {needle}")
    for needle in ("type=handoff", "任务消息", "最高级别"):
        if needle not in tw._HANDOFF_PROMPT_DECL:
            fails.append(f"_HANDOFF_PROMPT_DECL 缺少: {needle}")
    if "非主会话" not in tw._AUTOREPLY_PREFIX_TMPL:
        fails.append("_AUTOREPLY_PREFIX_TMPL 缺少身份声明「非主会话」")

    # 2) prompt 构造处必须引用常量（而非内联字符串）
    src_info = inspect.getsource(tw.process_messages)
    if "_INFO_PROMPT_DECL" not in src_info:
        fails.append("process_messages 的 prompt 未引用 _INFO_PROMPT_DECL")
    src_handoff = inspect.getsource(tw.process_handoffs)
    if "_HANDOFF_PROMPT_DECL" not in src_handoff:
        fails.append("process_handoffs 的 prompt 未引用 _HANDOFF_PROMPT_DECL")

    # 3) _auto_reply 必须用前缀模板包裹输出
    src_auto = inspect.getsource(tw._auto_reply)
    if "_AUTOREPLY_PREFIX_TMPL" not in src_auto:
        fails.append("_auto_reply 未引用 _AUTOREPLY_PREFIX_TMPL")
    # 模板含 nick 占位符且 format 后能产出可识别前缀
    try:
        probe = tw._AUTOREPLY_PREFIX_TMPL.format(sender_nick="测试昵称")
        if "测试昵称" not in probe or "非主会话" not in probe:
            fails.append(f"前缀模板 format 结果异常: {probe!r}")
    except (KeyError, IndexError) as e:
        fails.append(f"前缀模板占位符错误: {e}")

    if fails:
        for f in fails:
            print("FAIL:", f)
        sys.exit(1)
    print("PASS")


if __name__ == "__main__":
    main()
