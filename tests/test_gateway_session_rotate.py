"""Gateway 会话名轮换的行为契约：墓碑(409 session_deleted)/chat 404 必须换新名而不是同名重建。

背景 2026-12-11：网关 DELETE 后把 id 记成墓碑，POST 重建返回 409 session_deleted、
chat 返回 404。watcher 原来"删了再同名重建"→ 永久 404 → 每条消息退避重试 →
对端看到同一内容反复投递（重复消息）。本用例锁住自愈路径。
"""
import io
import json
import os
import sys
import tempfile
import unittest
import urllib.error

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

TMP = tempfile.mkdtemp(prefix="gw_sess_")
os.environ["TETHER_SESSION_STATE"] = os.path.join(TMP, "sess.json")
os.environ.setdefault("TETHER_NOTIFY_DISABLE", "1")

import tether_watcher as tw  # noqa: E402


class _Resp(io.BytesIO):
    def __enter__(self):
        return self

    def __exit__(self, *a):
        self.close()

    def close(self):
        pass


def _http_error(code, body):
    return urllib.error.HTTPError("http://x", code, "err", {}, io.BytesIO(body.encode()))


class SessionRotateTest(unittest.TestCase):
    def setUp(self):
        tw._ENSURED_GW_SESSIONS.clear()
        tw.GATEWAY_SESSION = "tether-watcher"
        try:
            os.remove(tw.SESSION_STATE_FILE)
        except OSError:
            pass
        self.orig = tw.urllib.request.urlopen

    def tearDown(self):
        tw.urllib.request.urlopen = self.orig

    def test_409_tombstone_rotates_to_new_name(self):
        calls = []

        def fake(req, timeout=None):
            calls.append(req.full_url)
            if req.full_url.endswith("/api/sessions"):
                raise _http_error(409, '{"error":{"code":"session_deleted"}}')
            return _Resp(b'{"ok":true}')

        tw.urllib.request.urlopen = fake
        tw._ensure_gateway_session()
        self.assertNotEqual(tw.GATEWAY_SESSION, "tether-watcher")
        self.assertTrue(tw.GATEWAY_SESSION.startswith("tether-watcher-"))
        self.assertEqual(json.load(open(tw.SESSION_STATE_FILE))["active"], tw.GATEWAY_SESSION)

    def test_409_plain_exists_keeps_name(self):
        def fake(req, timeout=None):
            raise _http_error(409, '{"error":{"code":"already_exists"}}')

        tw.urllib.request.urlopen = fake
        tw._ensure_gateway_session()
        self.assertEqual(tw.GATEWAY_SESSION, "tether-watcher")

    def test_chat_404_rotates_then_succeeds(self):
        seq = {"n": 0}

        def fake(req, timeout=None):
            if req.full_url.endswith("/chat"):
                seq["n"] += 1
                if seq["n"] == 1:
                    raise _http_error(404, '{"error":{"code":"session_not_found"}}')
                return _Resp(json.dumps({"message": {"content": "ok-answer"}}).encode())
            return _Resp(b'{"ok":true}')

        tw.urllib.request.urlopen = fake
        out, err = tw._gateway_chat("hello")
        self.assertEqual(out, "ok-answer")
        self.assertIsNone(err)
        self.assertTrue(tw.GATEWAY_SESSION.startswith("tether-watcher-"))

    def test_persisted_name_survives_reload(self):
        tw._rotate_gateway_session("test")
        name = tw.GATEWAY_SESSION
        self.assertEqual(tw._load_session_name(), name)


if __name__ == "__main__":
    unittest.main(verbosity=2)
