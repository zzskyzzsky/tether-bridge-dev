"""GATEWAY_CHAT_TIMEOUT 可配 + 超时重试前先核 acked 的行为契约。

背景（2026-12-11 mac 实测根因）：多工具长回合合法地超过 600s → watcher 判 llm 失败 →
60s 后重试同一条 → 同一段正文被重新投给 agent，每次一整轮 LLM（当天正文收到 3 次）。
两条修复各自的契约由本用例锁住：
  1) GATEWAY_CHAT_TIMEOUT 读环境变量（默认 600，窗口期 drop-in 抬到 1800）
  2) 退避重试前先查库：acked=1 说明已被别处处理 → 取消重试，不再烧一整轮
"""
import os
import sqlite3
import sys
import tempfile
import unittest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

os.environ.setdefault("TETHER_NOTIFY_DISABLE", "1")

import tether_watcher as tw  # noqa: E402

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))


def _timeout_in_subprocess(env_value):
    """在干净子进程里取常量：环境变量是 import 时求值的，同进程已被别的用例抢先导入。"""
    import subprocess
    env = {k: v for k, v in os.environ.items() if k != "GATEWAY_CHAT_TIMEOUT"}
    if env_value is not None:
        env["GATEWAY_CHAT_TIMEOUT"] = env_value
    out = subprocess.run(
        [sys.executable, "-c", "import tether_watcher as t; print(t.GATEWAY_CHAT_TIMEOUT)"],
        cwd=ROOT, env=env, capture_output=True, text=True, timeout=120)
    return out.stdout.strip(), out.stderr.strip()


class TimeoutFromEnvTest(unittest.TestCase):
    def test_env_overrides_default(self):
        got, err = _timeout_in_subprocess("1800")
        self.assertEqual(got, "1800", err[-300:])

    def test_default_is_600(self):
        got, err = _timeout_in_subprocess(None)
        self.assertEqual(got, "600", err[-300:])


class RetryGuardTest(unittest.TestCase):
    """_inbound_ready 在退避到期时必须先核 acked，避免重复跑 LLM。"""

    def setUp(self):
        self.tmp = tempfile.mkdtemp(prefix="retry_guard_")
        self.db = os.path.join(self.tmp, "tether.db")
        conn = sqlite3.connect(self.db)
        conn.execute("CREATE TABLE messages (id TEXT PRIMARY KEY, acked INTEGER DEFAULT 0)")
        conn.commit()
        conn.close()
        # _already_acked 用模块级 __file__ 定位 tether.db → 指到临时库
        self._orig_file = tw.__file__
        tw.__file__ = os.path.join(self.tmp, "tether_watcher.py")
        tw._FAILED_ATTEMPTS.clear()
        tw._SKIP_LOG_TS.clear()

    def tearDown(self):
        tw.__file__ = self._orig_file
        tw._FAILED_ATTEMPTS.clear()
        tw._SKIP_LOG_TS.clear()

    def _row(self, mid, acked):
        conn = sqlite3.connect(self.db)
        conn.execute("INSERT OR REPLACE INTO messages (id, acked) VALUES (?,?)", (mid, acked))
        conn.commit()
        conn.close()

    def test_already_acked_reads_db(self):
        self._row("aaaaaaaa-1", 1)
        self._row("bbbbbbbb-2", 0)
        self.assertTrue(tw._already_acked("aaaaaaaa-1"))
        self.assertFalse(tw._already_acked("bbbbbbbb-2"))

    def test_already_acked_unknown_id_and_empty(self):
        self.assertFalse(tw._already_acked("no-such-id"))
        self.assertFalse(tw._already_acked(""))

    def test_retry_cancelled_when_already_acked(self):
        # 退避早已到期（last_fail_ts=0）→ 本会重试；但库里已 acked=1 → 必须取消
        self._row("cccccccc-3", 1)
        tw._FAILED_ATTEMPTS["cccccccc-3"] = [1, 0.0, "llm"]
        self.assertFalse(tw._inbound_ready("cccccccc-3"))
        self.assertNotIn("cccccccc-3", tw._FAILED_ATTEMPTS)

    def test_retry_allowed_when_still_unacked(self):
        self._row("dddddddd-4", 0)
        tw._FAILED_ATTEMPTS["dddddddd-4"] = [1, 0.0, "llm"]
        self.assertTrue(tw._inbound_ready("dddddddd-4"))
        self.assertIn("dddddddd-4", tw._FAILED_ATTEMPTS)

    def test_unfailed_message_still_ready(self):
        self.assertTrue(tw._inbound_ready("never-failed"))


if __name__ == "__main__":
    unittest.main(verbosity=2)
