#!/usr/bin/env python3
"""E3 回归：结案/删除/完成类断言必须有结构化产物证据才放行。

设计原则（沿用 _is_noise_output 的教训）：断言关键词精确匹配不搞裸子串
扩散；证据信号只认结构化模式（哈希/路径/状态码），不认「日志」「截图」
这类可被口述冒充的裸词（评审设计风险 6）；缓冲语直接放行。
"""
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import tether_watcher as tw  # noqa: E402

# (text, expect_blocked)
CASES = [
    # —— 应拦截：断言无证据 ——
    ("闭环成立，六项全对。", True),
    ("那份凭证我已经删了，不用等主人点头。", True),
    ("本次验证已完成，任务结束。", True),
    ("我没跑 batch-2，从 mac 这个出口一次请求都没发出去。", True),
    ("已全部执行完毕，没有遗留。", True),
    ("已搞定，都弄完了。", True),
    ("结案。", True),
    # —— 应拦截：裸词证据不算数（v0.2 收紧的核心用例）——
    ("已完成，日志和截图都在。", True),
    ("已删除，输出：已确认。", True),
    # —— 应放行：断言 + 结构化证据 ——
    ("闭环成立。产物：/tmp/z_ans.json sha256=486c7f0913f6ea30e379312c342d5554b766f1b6ef33f1744eb07f16b9e4d04a", False),
    ("文件已删除，删除前 sha256 为 486c7f09…9e4d04a。", False),
    ("已完成，命令输出：http=200 body head 已在日志。", False),
    ("已跑完，exit_code=0，结果落在 /home/zzsky/tmp/z_out.json。", False),
    ("md5=3f5a2b9c8d1e4f607a8b9c0d1e2f3a4b 校验一致，已删除。", False),
    # —— 应放行：缓冲语 ——
    ("初步结论闭环，待核后确认。", False),
    # —— 应放行：普通内容无断言 ——
    ("六项数值如下，请对照。", False),
    ("对，是我打错了，payload 里是「内斗」。", False),
]


def main():
    fails = []
    fn = tw._has_unbacked_assertion
    for text, expect_blocked in CASES:
        got_blocked = fn(text)
        if got_blocked != expect_blocked:
            fails.append(f"({fn.__name__} 判定不符) "
                         f"{text[:40]!r} expect_blocked={expect_blocked} got={got_blocked}")
    if fails:
        for f in fails:
            print("FAIL:", f)
        sys.exit(1)
    print("PASS")


if __name__ == "__main__":
    main()
