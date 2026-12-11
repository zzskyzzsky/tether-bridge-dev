"""入站风暴闸的行为契约（2026-12-11）：窗口内超过配额的消息丢弃且不入库。

背景：对端的"重复消息"是摘要式改写（实测归一化相似度仅 0.09–0.42，文本去重抓不到），
只能按条数限幅。本用例锁住：配额内放行、超限丢弃、窗口滑走后恢复、审计留痕。
"""
import os
import sqlite3
import sys
import tempfile
import time
import unittest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

TMP = tempfile.mkdtemp(prefix="tether_rate_")
os.environ["TETHER_DB_PATH"] = os.path.join(TMP, "t.db")
os.environ["TETHER_NOTIFY_DISABLE"] = "1"
os.environ["TETHER_PEER_KEY"] = "test-peer"
os.environ["TETHER_INBOUND_RATE_MAX"] = "3"
os.environ["TETHER_INBOUND_RATE_WINDOW"] = "600"

import tether_server as ts  # noqa: E402


class InboundRateTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.c = ts.app.test_client()

    def tearDown(self):
        with sqlite3.connect(ts.DB_PATH) as conn:
            conn.execute("DELETE FROM messages")
            conn.execute("DELETE FROM dedup_seen")
            conn.execute("DELETE FROM dedup_log")

    def post(self, i):
        return self.c.post("/message", json={
            "from": "zzsky-mbp (mac-弟弟)", "sender": "zzsky-mbp (mac-弟弟)",
            "message": f"第 {i} 条不同的汇报内容，长度足够，内容 {i * 7919}", "type": "info"
        }).get_json()

    def test_within_quota_passes(self):
        rs = [self.post(i) for i in range(3)]
        self.assertTrue(all("dropped" not in r for r in rs), rs)

    def test_over_quota_dropped(self):
        for i in range(3):
            self.post(i)
        r = self.post(99)
        self.assertEqual(r.get("dropped"), "rate_limited")

    def test_dropped_not_stored(self):
        for i in range(3):
            self.post(i)
        self.post(99)
        with sqlite3.connect(ts.DB_PATH) as conn:
            n = conn.execute("SELECT COUNT(*) FROM messages").fetchone()[0]
        self.assertEqual(n, 3)

    def test_window_slide_recovers(self):
        for i in range(3):
            self.post(i)
        self.assertEqual(self.post(98).get("dropped"), "rate_limited")
        # 把已入库消息的时间推老，模拟窗口滑过
        with sqlite3.connect(ts.DB_PATH) as conn:
            conn.execute("UPDATE messages SET received_at = ?",
                         ("2026-12-11T00:00:00+00:00",))
            conn.commit()
        self.assertNotIn("dropped", self.post(97))

    def test_audit_trail(self):
        for i in range(3):
            self.post(i)
        self.post(99)
        with sqlite3.connect(ts.DB_PATH) as conn:
            n = conn.execute("SELECT COUNT(*) FROM dedup_log WHERE action='rate_limited'").fetchone()[0]
        self.assertEqual(n, 1)


if __name__ == "__main__":
    unittest.main(verbosity=2)
