# Tether 双线冲突修复计划（E1+E2+E4+E3 第一波）v0.2

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

> **v0.2 修订说明（2026-12-15，依据 tp 评审 `2026-12-15-tether-incident-fixes-review-tp.md`）**
> v0.1 → v0.2 的实质变化（每条已在代码里核实）：
> 1. **E1 重新设计**：v0.1 让 handoff 在主循环同步执行，主循环会被单个回合阻塞至 `GATEWAY_CHAT_TIMEOUT`（tp 默认 600s，mac 配了 1800s），期间轮询/自愈/outgoing 重试全部停摆。改为：handoff 保留 worker 线程，但所有 gateway 回合统一经 `_gw_turn` 全局互斥；`process_messages` 侧用**非阻塞 try-acquire**，拿不到锁就本轮跳过（消息保持未 ack，下轮 2s 轮询自然重试），主循环永不阻塞。
> 2. **E1 测试重写**：v0.1 的测试直接开两个线程调 `_gw_turn`，只测了锁本身、没测接线。v0.2 的测试走真实入口（`process_messages` 的 gateway 调用 + `process_handoffs`），断言 handoff 回合在飞期间 info 不发起第二个 `/chat` 且快速返回、handoff 结束后 info 才开始。
> 3. **E3 改为"缓冲替换"而非"拦截丢弃"**：v0.1 命中即 return，但 `_auto_reply` 返回后 `process_messages` 仍会 `_ack_incoming` → 对端永久沉默且不重发。v0.2 命中后把输出替换为中性缓冲话术**照常走发送路径**，对端能收到"已转人工确认"的回复，主人收告警通知（带节流）。
> 4. **E3 证据信号收紧**：v0.1 把"日志""截图""输出："这类裸词当证据，太松；且断言词表漏"已搞定/done"。v0.2 改结构化正则：64-hex sha256、截断哈希、绝对路径、`http=\d{3}`、`exit_code`；断言词补齐。
> 5. **E4 mac 侧 sed 改为 heredoc 脚本**：远程单引号内嵌 sed 的转义脆弱且 `sed -i` 无匹配时静默 exit 0，`&&` 链可能看似成功实则没改。改为 `ssh 'bash -s' <<'EOF'` + `set -e` + `grep -qx` 硬断言。注：v0.1 里该 sed 的实际字节是单个 `\$`，本地实测可正确替换——tp 评审对转义形式的具体诊断与文件不符，但"静默失败不可接受"的风险判断成立，仍按更稳的方式重写。
> 6. **E2 prompt 文本抽成共享常量**：v0.1 的测试 needle 与实现字符串不一致（`"…冲突时以任务消息为准"` vs 实现的 `"…冲突时，以 handoff 为准并向上回抛…"`；`"【tp-watcher 代答"` vs 实现用 sender_nick 变量），测试会常红。v0.2 定义模块级常量，prompt 与测试都引用同一来源。
> 7. **E1 实验记录落盘**：新增 `docs/2026-12-15-gateway-snapshot-experiment.md` 记录 A/B 实验细节。
> 8. **Task 6 验收改为硬断言**：新增日志时间序断言（handoff ✅ 完成必须早于 info ▶ 处理开始；无重叠回合），gateway 回合加起止时间戳日志。

**Goal:** 消除 2026-12-14 事故的四个结构性根因：并发投递下排队回合用陈旧快照产出假陈述（E1）、auto-reply 冒充任务指令（E2）、发信人身份经 relay 被抹平（E4）、无产物结论可外发（E3）。

**Architecture:** 全部改动集中在 watcher 层（`tether_watcher.py`）+ 两端 systemd 配置，不动 hermes 核心代码、不动 relay、不动 server。E1 把 handoff 从"发现即起子线程"改为"全部 gateway 回合经 `_gw_turn` 全局互斥串行"（handoff 保留 worker 线程，主循环 info 侧非阻塞让路），使每次 gateway `/chat` 都在前一回合结束后才发出——A/B 实验记录见 `docs/2026-12-15-gateway-snapshot-experiment.md`。E4 改环境变量使两端直连（tailscale 100.x，双向 health 已实测连通），恢复 sender 昵称语义。E2/E3 是 prompt 与出口闸门的纯函数改造，配套现有 `tests/` 自含测试框架（不依赖 pytest）。

**Tech Stack:** Python 3.11（`~/.hermes/tether/venv`）、systemd user units、SQLite（tether.db）、GitHub 远端 `tether-bridge-dev`。

**前置事实（已验证，写计划时确认过的）**
- tp HEAD `e63b25f`，工作区干净；tp/mac 两端 `tether_watcher.py` md5 一致（`bf50323455bed3443ff90d9f9943eb5a`）
- 两端 systemd `Environment=TETHER_PEER_HOST=vps-tencent-1`（即 relay）；tp nick=`tp-小钉hermes`，mac nick=`mac-弟弟`
- 直连地址：tp=`100.102.54.90`、mac=`100.81.192.38`，双向 `:9003/health` 用 `_DIRECT_OPENER` 已通（Clash 只拦系统代理流量，watcher 的 `_opener_for` 对 100.x 自动绕开）
- gateway `/api/sessions/{id}/chat` 并发排队回合用入队快照（A/B 实测，记录见 `docs/2026-12-15-gateway-snapshot-experiment.md`），body 参数 `history_from_session` 无效（`api_server.py:2822` 的 run_kwargs 不读 body）
- `process_messages` 对未 ack 消息每轮（2s）重新拉取并按退避门槛筛选，"本轮跳过不处理"的消息自然在后续轮次重试——这是 E1 非阻塞让路可行的前提（`_inbound_ready` :1575、`_should_log_skip` :1600）
- 会话 DELETE 后同名重建 409（墓碑），测试会话已全部清理
- `tests/test_*.py` 是自含 main 脚本，`python3 tests/test_x.py` 直接跑，全绿基线

**改动面与回滚总览**

| 任务 | 改什么 | 回滚 |
|---|---|---|
| E1 | `tether_watcher.py` gateway 回合互斥 + handoff 调度（约 50 行） | `git revert` 单 commit |
| E2 | `tether_watcher.py` 两处 prompt 文本 + auto-reply 前缀（约 15 行） | `git revert` 单 commit |
| E3 | `tether_watcher.py` 新增出口断言检查 + `_auto_reply` 一处调用（约 50 行含表） | `git revert` 单 commit |
| E4 | 两端 `tether-watcher.service` 的 `Environment=TETHER_PEER_HOST=` | 改回 `vps-tencent-1` + daemon-reload + restart |

每个任务独立提交、独立回滚。E4 是配置变更，单独执行（不进 git）。

**部署顺序**：E1+E2+E3 一次 commit 序列完成并推送 → tp/mac 各自拉取 → 先 mac 后 tp 重启 watcher → 最后两端改 E4 配置并重启。mac 侧改动通过 git pull（同一仓库）或 scp 推送。

---

### Task 1: E1 — 所有 gateway 回合全局互斥串行（handoff 保留 worker 线程）

**背景**：`process_handoffs()`（`tether_watcher.py:1850-1949`）发现 handoff 文件后立即 `threading.Thread(target=_run_handoff)` 起子线程调 `_gateway_chat(prompt)`（`:1912`，不传 session → 主会话）。主循环的 `process_messages()` 同时也在对 info 消息调 `_gateway_chat(prompt, session=used_session)`（`:1757`，session 通常也是主会话）。两条路径并发 POST 同一 gateway 会话 → 排队回合用入队快照 → 15:39:34 假否认（实验记录：`docs/2026-12-15-gateway-snapshot-experiment.md`）。

**设计取舍（v0.2）**：
- ❌ 不采用"handoff 在主循环同步执行"（v0.1 方案）：单回合可阻塞主循环至 `GATEWAY_CHAT_TIMEOUT`（tp 600s / mac 配置 1800s），期间 `process_messages`、`_self_heal`、`_check_outgoing_retry`、`_cleanup_old_messages` 全部停摆——评审指出的主循环冻结风险成立。
- ✅ 采用"handoff 保留 worker 线程 + 所有 gateway 回合经 `_gw_turn` 互斥"：
  - handoff 线程对 `_GW_TURN_LOCK` 做**阻塞** acquire（拿不到就等，最坏等到 info 回合结束）；
  - `process_messages` 的 info 路径做**非阻塞** try-acquire，拿不到就**本轮跳过该消息**（不 ack、不标记失败，保持未处理状态，2s 后下轮重试）——主循环永不阻塞，自愈/重试/清理照常运行；
  - handoff worker 用模块级标志守卫：同一时刻只有一个 handoff 在执行，`process_handoffs` 发现已有 worker 在跑就本轮返回（handoff 文件已删、未 ack 时由 `_recover_next_handoff` 机制兜底）；
  - `_gateway_chat` 内部有"退避重试前先核 acked"的逻辑（commit `e63b25f`），跳过轮不产生副作用。

**Files:**
- Modify: `~/.hermes/tether/tether_watcher.py`（`_try_post` 附近新增 `_gw_turn` 等约 50 行；`process_messages` :1757 调用点；`process_handoffs` :1909-1948；`main` :2284 附近加注释）
- Test: `tests/test_handoff_serial.py`（新建，**走真实入口**，不直接测锁）

- [ ] **Step 1: 写失败测试**

测试设计（回应评审"测试只测锁不测接线"）：不手动开线程调 `_gw_turn`，而是把假 gateway 做成慢端点（0.3s），同时驱动真实入口——`process_handoffs()` 在主线程跑（它内部自己起 worker 线程），`process_messages()` 用注入的假消息在另一线程跑。断言三点：(i) handoff 回合在飞时 info 侧的 `/chat` 没有发起（假 gateway 只收到 1 个请求）且 `process_messages` 快速返回；(ii) handoff 结束后 info 的 `/chat` 才开始（时间序）；(iii) 不发生线程堆积。

```python
#!/usr/bin/env python3
"""E1 回归：handoff 回合在飞期间，process_messages 不得并发发起第二个 /chat。

走真实入口接线（评审 v0.1 意见：不能只测锁本身）：
- 假 gateway 是慢端点（0.3s），记录每个请求的 kind 与起止时间；
- 主线程调 process_handoffs()（内部起 worker 线程跑 handoff 回合）；
- 另一线程立刻调 process_messages()（消息由 _tether_get stub 注入）。
断言：
  1. 两者请求不重叠（handoff end <= info start，或 info 被本轮跳过）；
  2. info 被跳过时 process_messages 快速返回（< 0.1s，不阻塞等待锁）；
  3. handoff 完成后 info 的回合才开始（时间序）。
"""
import os
import sys
import json
import time
import threading
import urllib.request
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
    tw.process_handoffs()   # 主线程等 worker 完成（join 语义）
    th.join()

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
```

注意：本测试依赖 Task 1 Step 3 引入的互斥接线（`_gw_turn` + info 非阻塞让路 + handoff worker 守卫），先写它会在旧代码下失败——旧代码里 info 请求会在 handoff 回合进行中发出（重叠断言命中）。测试内 kind 判定用的是 Task 2 之后的 prompt 首行 `[Tether 任务 type=handoff]`；若按任务序先做 Task 1，此行临时用 `[Tether Handoff]`（v0.1 现行文本），做 Task 2 时同步更新——为免踩这个坑，**建议执行顺序 Task 2 → Task 1**（两者独立 commit，顺序可换；下文"执行顺序"节已按此调整）。

- [ ] **Step 2: 跑测试确认失败**

Run: `cd ~/.hermes/tether && python3 tests/test_handoff_serial.py`
Expected: FAIL，`info 回合 … 在 handoff 结束之前发起 → 并发入队复现`（退出码非 0）

- [ ] **Step 3: 实现互斥串行**

在 `~/.hermes/tether/tether_watcher.py` 中：

(a) 在 `_try_post` 定义附近（`:1070` 后）加回合互斥体与 handoff worker 守卫：

```python
# ── E1: gateway 回合互斥（2026-12-14 事故修复，v0.2 设计）────────────
# gateway 对同一会话的并发 /chat 会排队，且排队回合用「入队时刻」的历史快照
# （A/B 实测，docs/2026-12-15-gateway-snapshot-experiment.md）：handoff 执行
# 期间落地的工具结果，晚入队的 info 回合看不见 → 产出与事实矛盾的回复并外发。
# 修法：所有 /chat 收敛到这个互斥体。
#   - handoff 线程：阻塞 acquire（宁可等，不可并发入队）；
#   - process_messages info 路径：非阻塞 try-acquire，拿不到→本轮跳过该消息
#     （不 ack、不记失败，2s 后下轮重试），主循环与自愈永不阻塞。
_GW_TURN_LOCK = threading.Lock()
_HANDOFF_WORKER_RUNNING = threading.Event()


def _gw_turn(run_once, blocking=True):
    """在全局互斥下执行一个 gateway 回合。

    run_once: 零参函数，内部应调用一次 _gateway_chat 并返回其结果。
    blocking=True（handoff 用）：等锁，保证回合串行。
    blocking=False（info 用）：拿不到锁返回 _GW_TURN_BUSY 哨兵，调用方跳过本轮。
    """
    if blocking:
        with _GW_TURN_LOCK:
            return run_once()
    if not _GW_TURN_LOCK.acquire(blocking=False):
        return _GW_TURN_BUSY
    try:
        return run_once()
    finally:
        _GW_TURN_LOCK.release()


# info 路径让路哨兵：process_messages 见到它就跳过本条消息（保持未 ack）
_GW_TURN_BUSY = ("__gw_turn_busy__", None)
```

(b) `process_messages` 里 `:1757` 的调用改为非阻塞让路（原代码）：

```python
            if _is_gateway_alive():
                used_session = _session_for_attempt(mid_key)
                output, err = _gateway_chat(prompt, session=used_session)
                if err is None and output is not None:
```

改为：

```python
            if _is_gateway_alive():
                used_session = _session_for_attempt(mid_key)
                result = _gw_turn(
                    lambda: _gateway_chat(prompt, session=used_session),
                    blocking=False)
                if result is _GW_TURN_BUSY:
                    # E1: 有别的 gateway 回合在飞（多半是 handoff）→ 本轮让路。
                    # 不 ack、不记失败：消息保持未处理，2s 后下轮重试。
                    log(f"⏭ {mid} gateway 忙（其它回合在飞），本轮让路")
                    continue
                output, err = result
                if err is None and output is not None:
```

(c) `process_handoffs` 的 `_run_handoff`（`:1909-1944`）改为 worker + 阻塞互斥：

```python
    # E1: 单 worker 守卫——同一时刻只跑一个 handoff；正在跑时本轮直接返回。
    # 文件已在下方删除，未处理消息由 _recover_next_handoff 兜底恢复。
    if _HANDOFF_WORKER_RUNNING.is_set():
        log("⏭ 已有 handoff worker 在跑，本轮跳过（等待其完成）")
        return

    def _run_handoff(sender=sender, msg_id=msg_id):
        _HANDOFF_WORKER_RUNNING.set()
        try:
            output = None
            try:
                log(f"⏳ gateway 回合开始: handoff {msg_id[:8] if msg_id else '?'} "
                    f"@ {time.strftime('%H:%M:%S')}")
                output, error = _gw_turn(lambda: _gateway_chat(prompt), blocking=True)
                log(f"⏳ gateway 回合结束: handoff {msg_id[:8] if msg_id else '?'} "
                    f"@ {time.strftime('%H:%M:%S')}")
                if output:
                    log(f"✅ Handoff 处理完成 ({len(output)} chars)")
                    _write_handoff_result(sender, summary[:40], output[:500])
                else:
                    log(f"⚠️ Handoff Gateway 无输出: {error[:80] if error else 'unknown'}")
            except Exception as e:
                log(f"❌ Handoff 异常: {str(e)[:80]}")
            # …（此处原 :1921-1944 的 Report/auto-reply/_ack_handoff/_recover 逻辑原样保留）
        finally:
            _HANDOFF_WORKER_RUNNING.clear()

    t = threading.Thread(target=_run_handoff, daemon=True)
    t.start()
    log("🔀 Handoff 已交给 worker 线程处理（回合经 _gw_turn 互斥）")
```

（注：worker 守卫的 check 与 `_HANDOFF_WORKER_RUNNING.set()` 之间有竞态窗口，但 `process_handoffs` 只被主循环单线程调用，不会并发进入，Event 守卫足够。）

(d) info 侧同样加回合起止日志（`:1757` 改造处追加）：

```python
                log(f"⏳ gateway 回合开始: info {mid} @ {time.strftime('%H:%M:%S')}")
                …（_gw_turn 调用）
                log(f"⏳ gateway 回合结束: info {mid} @ {time.strftime('%H:%M:%S')}")
```

（日志供 Task 6 的时序硬断言用；`⏳` 行与既有 `▶`/`✅` 行风格一致。）

(e) `main()`（`:2284-2285`）加注释说明顺序保证（无需改逻辑——`process_messages` 两连跑排空 info 后才轮到 `process_handoffs`，且两者回合已互斥）：

```python
            # E1: handoff 在 info 排空之后处理；info 与 handoff 的 gateway 回合
            # 均经 _gw_turn 互斥，即使交错也不会并发入队（info 侧非阻塞让路）。
            process_handoffs()
```

(f) 头部 import 确认有 `threading`（`:1` 区已有，无需新增）。

- [ ] **Step 4: 跑测试确认通过**

Run: `cd ~/.hermes/tether && python3 tests/test_handoff_serial.py`
Expected: `PASS`

- [ ] **Step 5: 跑全部既有回归**

Run: `cd ~/.hermes/tether && for t in tests/test_*.py; do python3 $t; done`
Expected: 全部输出含 `PASS` 或 `ALL PASS` 或 `OK`（注意：test_handoff_serial.py 本轮也在内）

- [ ] **Step 6: 提交**

```bash
cd ~/.hermes/tether
git add tether_watcher.py tests/test_handoff_serial.py
git commit -m "fix(watcher): gateway 回合全局互斥——handoff 与 info 不再并发入队（E1）

gateway 同一会话并发 /chat 时，排队回合用入队时刻的历史快照（A/B 实验
docs/2026-12-15-gateway-snapshot-experiment.md），handoff 执行期间落地的
工具结果对晚入队的 info 回合不可见，曾产出「我没跑 batch-2」的虚假否认
并被自动回复外发。所有回合经 _gw_turn 互斥：handoff 线程阻塞等锁、info
路径非阻塞让路（消息保持未 ack 下轮重试），主循环与自愈不再被长回合阻塞。"
```

---

### Task 2: E2 — prompt 带 type 与消息级别声明 + auto-reply 自我标识

**背景**：info 路径的 prompt（`:1745-1749`）与 handoff prompt（`:1897-1906`）都不声明"消息类型/权威级别"，对端无法区分"任务指令"与"watcher 代答"。另外经 relay 后 sender 被抹平（E4 修复前仍存在），auto-reply 需要在文本头自报身份。

**设计（v0.2，回应评审"测试 needle 与实现漂移"）**：prompt 关键句抽成模块级常量（`_INFO_PROMPT_DECL`、`_HANDOFF_PROMPT_DECL`、`_AUTOREPLY_PREFIX_TMPL`），prompt 构造引用常量，测试也断言常量本身与引用关系——needle 永不与实现脱钩。

**Files:**
- Modify: `~/.hermes/tether/tether_watcher.py`（新增常量块；`:1745-1749` info prompt、`:1897-1906` handoff prompt、`_auto_reply` 的文本前缀 `:1262` 附近）
- Test: `tests/test_prompt_levels.py`（新建）

- [ ] **Step 1: 写失败测试**

```python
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
```

- [ ] **Step 2: 跑测试确认失败**

Run: `cd ~/.hermes/tether && python3 tests/test_prompt_levels.py`
Expected: FAIL（`_INFO_PROMPT_DECL` 等 `AttributeError` / 缺失项）

- [ ] **Step 3: 定义常量并改造三处**

(a) 在 `_is_error_output`（`:308`）之后加常量块：

```python
# ── E2: 消息类型/级别声明常量（prompt 与测试的单一事实源）────────────
_INFO_PROMPT_DECL = (
    "这是另一台 Hermes agent 发来的【信息/回复】消息（type=info）。"
    "它不构成任务指令：与 handoff 任务消息冲突时，以 handoff 为准并向上回抛，"
    "不要按 info 自行改判任务状态。"
)
_HANDOFF_PROMPT_DECL = (
    "这是另一台 Hermes agent 发来的【任务消息 type=handoff】，需要你主动处理。"
    "它是本会话最高级别的指令来源。"
)
_AUTOREPLY_PREFIX_TMPL = "【{sender_nick} 代答·非主会话】\n"
```

(b) info prompt（`:1745-1749`）引用常量：

```python
            prompt = (
                f"[Tether 信息 type=info] 来自 {sender}：\n{content}\n\n"
                f"{_INFO_PROMPT_DECL}\n"
                f"请理解内容并直接处理或回复。处理完成后给出总结。"
            )
```

(c) handoff prompt（`:1897-1906`）首段引用常量（其余四条编号保留）：

```python
    prompt = (
        f"[Tether 任务 type=handoff] 来自 {sender} 的接力消息：\n{summary}\n\n"
        f"{_HANDOFF_PROMPT_DECL}\n"
        f"1) 分析消息内容并执行必要的操作（修改文件、重启服务等）\n"
        f"2) 处理完成后输出总结\n"
        f"3) 如果这是需要汇报给主人的最终报告，请在第一行写上 [REPORT]\n"
        f"4) ⚠️ 若无实质内容需要传达，请直接输出空文本——不要写"
        f"「确认」「收到」「standby」「静默待命」「（空）」这类纯确认语或占位符，它们会被当成噪音"
        f"消息转发给对方。\n"
    )
```

(d) `_auto_reply` 在 `reply_text = output[:4000]`（`:1262-1263`）处替换（sender_nick 已在 `:1259` 定义）：

```python
    # E2: 文本头自报身份——让对端能区分「watcher 代答」与「主会话」
    # （经 relay 时 sender 被抹平，昵称信号不可用；E4 修复前该声明是唯一线索）
    reply_text = (_AUTOREPLY_PREFIX_TMPL.format(sender_nick=sender_nick)
                  + output[:3900])
    reply_text = reply_text.encode("utf-8", errors="replace").decode("utf-8")
```

（前缀稳定，不影响 `:1266+` 的 30s 去重语义——去重查询用的就是加前缀后的 `reply_text`。）

- [ ] **Step 4: 跑测试确认通过**

Run: `cd ~/.hermes/tether && python3 tests/test_prompt_levels.py`
Expected: `PASS`

- [ ] **Step 5: 跑全部既有回归 + 提交**

Run: `cd ~/.hermes/tether && for t in tests/test_*.py; do python3 $t; done`
Expected: 全绿。**注意**：`test_handoff_serial.py`（Task 1）的 kind 判定 needle 须与本步的 handoff prompt 首行一致（`[Tether 任务 type=handoff]`）；若 Task 1 先做且当时用旧文本 `[Tether Handoff]`，本步提交里一并更新测试 needle。

```bash
cd ~/.hermes/tether
git add tether_watcher.py tests/test_prompt_levels.py
git commit -m "fix(watcher): prompt 带 type/级别声明 + auto-reply 自报身份（E2）

对端无法区分「任务指令」与「watcher 代答」是 2026-12-14 事故的成因之一：
info prompt 里「请直接处理或回复」被当成任务指令执行。info/handoff 两路
prompt 显式声明 type 与冲突裁决规则（info 不构成任务指令、以 handoff 为
准并回抛）；auto-reply 文本头加「代答·非主会话」标识。声明文本抽为模块
级常量，测试断言常量与引用关系，杜绝 needle 漂移。"
```

---

### Task 3: E3 — 出口断言闸门（无产物不得外发结案类陈述）

**背景**：`_auto_reply`（`:1197`）只做三类过滤：占位符、报错文本、成本闸。"闭环成立""已删除""未执行"这类**事实断言**没有任何校验就外发。本次事故里假结案（`f2fda6f1`）、假否认（mac `dce84677`）都经此出口。

**设计（v0.2，两处评审必改）**：
1. **缓冲替换而非拦截丢弃**（评审必改 3）：v0.1 命中即 return，但 `process_messages` 在 `_auto_reply` 返回后仍会 `_ack_incoming`（`:1799-1800`）→ 对端永久沉默、无重试。v0.2 命中后把输出**替换为中性缓冲话术**照常走发送路径——对端收到"该结论待人工确认"的明确信号，主人收告警（带 600s 节流，防刷屏）。
2. **证据信号结构化**（评审设计风险 6）：v0.1 把"日志""截图""输出："这类裸词当证据、断言词漏"已搞定/done"。v0.2 证据只认结构化正则：64-hex sha256 / 32-hex md5、`…` 截断哈希、绝对路径、`http=\d{3}`、`exit_code`；断言词补齐。

**Files:**
- Modify: `~/.hermes/tether/tether_watcher.py`（`_is_error_output` 后新增函数与常量 `:309+`、`_auto_reply` 内 `:1225` 后插入调用）
- Test: `tests/test_assertion_gate.py`（新建）

- [ ] **Step 1: 写失败测试**

```python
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
```

- [ ] **Step 2: 跑测试确认失败**

Run: `cd ~/.hermes/tether && python3 tests/test_assertion_gate.py`
Expected: `AttributeError: module 'tether_watcher' has no attribute '_has_unbacked_assertion'`

- [ ] **Step 3: 实现闸门**

(a) 在 `_is_error_output`（`:308`）函数之后新增（E2 若先做，加在其常量块之后）：

```python
# ── E3: 出口断言闸门（2026-12-14 事故修复，v0.2）────────────────────
# 无产物支撑的结案/完成/删除/否认类陈述曾被自动回复外发并被对端采信
# （15:39:35 假闭环、mac 15:39:34 假否认）。原则：
#   1) 证据只认结构化信号（哈希/绝对路径/HTTP 状态码/exit_code），
#      「日志」「截图」这类裸词可被口述冒充，不作为证据（评审意见）；
#   2) 命中不丢弃——替换为中性缓冲话术照常发送（对端有明确回应信号，
#      不会因 ack 后永久沉默而无从重试），同时节流通知主人。
_ASSERTION_PAT = re.compile(
    r"闭环|已闭环|任务完成|验证完成|已完成|已全部完成|全部执行完毕|"
    r"已删除|已清掉|已 shred|我没跑|未执行|一次请求都没发|结案|"
    r"已搞定|搞定|\bdone\b|\bfinished\b"
)
_EVIDENCE_RES = (
    re.compile(r"\b[0-9a-f]{64}\b"),              # sha256 全哈希
    re.compile(r"\b[0-9a-f]{32}\b"),              # md5 全哈希
    re.compile(r"\b[0-9a-f]{6,24}…[0-9a-f]{4,12}\b"),  # 截断哈希
    re.compile(r"(?<![\w/])/(?:home|tmp|Users|var|opt|etc|root|mnt)/[\w./\-]+"),  # 绝对路径
    re.compile(r"\bhttp=\d{3}\b|\bHTTP \d{3}\b"),  # HTTP 状态码
    re.compile(r"\bexit_code=\d+\b|\b退出码[=:]?\s*\d+"),
)
_BUFFER_WORDS = ("待核", "待确认", "待复核", "疑似", "推测", "可能", "初步",
                 "待验证", "暂缓")
_ASSERTION_BUFFER_TEXT = (
    "【出口校验】本条回复含未附结构化证据（哈希/路径/状态码）的结论性表述，"
    "已暂缓外发，待人工确认后跟进。"
)
_ASSERTION_NOTIFY_COOLDOWN = 600.0  # 同内容告警 10 分钟内不重复
_assertion_notify_cache = {}  # content_key -> ts


def _has_unbacked_assertion(text):
    """结案/完成/删除类断言无结构化证据信号 → True（替换为缓冲话术外发）。"""
    t = (text or "").strip()
    if not t:
        return False
    if not _ASSERTION_PAT.search(t):
        return False
    if any(b in t for b in _BUFFER_WORDS):
        return False  # 自带缓冲语的「待核」结论放行
    if any(p.search(t) for p in _EVIDENCE_RES):
        return False  # 自带结构化证据放行
    return True


def _notify_owner_throttled(text):
    """主人告警，按内容键 600s 节流（_send_notification 自身另有 30s 内容去重）。"""
    key = text[:80]
    now = time.time()
    last = _assertion_notify_cache.get(key, 0.0)
    if now - last < _ASSERTION_NOTIFY_COOLDOWN:
        return
    _assertion_notify_cache[key] = now
    _send_notification(text)
```

（`re` 与 `time` 已在 `:9` import 行；`_send_notification` 已存在，handoff `[REPORT]` 路径在用。）

(b) `_auto_reply` 内、报错过滤块（`:1223-1225`）之后插入：

```python
    # E3: 无支撑断言不原样外发。不丢弃——替换为中性缓冲话术走正常发送路径，
    # 对端收到明确的「待人工确认」信号；主人收节流告警做最终裁决。
    if _has_unbacked_assertion(output):
        log(f"🚫 auto-reply 拦截：无结构化证据的结案/删除/完成类断言 "
            f"({output.strip()[:40]!r}) → 以缓冲话术替代外发 + 转主人通知")
        _notify_owner_throttled(
            f"[tp-watcher] auto-reply 出口拦截（原文本见日志，请人工核实后转告对方）：\n{output[:800]}")
        output = _ASSERTION_BUFFER_TEXT
```

（替换发生在噪音/报错过滤之后、目标解析之前 → 缓冲文本自然流经后续 dedup/发送/记账路径，`in_reply_to` 语义不变。缓冲文本本身不含断言词、含"暂缓"缓冲语，不会二次命中闸门。）

- [ ] **Step 4: 跑测试确认通过**

Run: `cd ~/.hermes/tether && python3 tests/test_assertion_gate.py`
Expected: `PASS`

- [ ] **Step 5: 跑全部既有回归 + 提交**

Run: `cd ~/.hermes/tether && for t in tests/test_*.py; do python3 $t; done`
Expected: 全绿。**特别注意** `test_watcher_noise.py` 的 REAL 放行用例与 `test_dedupe_and_cap.py` 构造的输出若含断言词，按测试输出在**测试里补证据信号或缓冲语**（不是放宽闸门）。

```bash
cd ~/.hermes/tether
git add tether_watcher.py tests/test_assertion_gate.py
git commit -m "fix(watcher): 出口断言闸门——无结构化证据的结案类陈述以缓冲话术替代外发（E3）

2026-12-14 事故中「闭环成立」「我没跑 batch-2」两条无证据断言经
auto-reply 外发并被对端采信。出口对这类断言检查结构化证据信号
（sha256/md5/截断哈希/绝对路径/HTTP 状态码/exit_code），缺失则替换为
「待人工确认」缓冲话术照常发送（对端不沉默、可跟进），并节流通知主人。"
```

---

### Task 4: 部署到 mac（git 同步 + 顺序重启）

**Files:**
- 无代码改动（同步 Task 1-3 的 commit 到 mac 并重启两侧 watcher）

- [ ] **Step 1: 推送到远端**

```bash
cd ~/.hermes/tether
git push origin main
```

Expected: push 成功（若 WSL 代理问题，用 `wsl-github-proxy` 记忆里的代理配置）

- [ ] **Step 2: mac 拉取并校验**

```bash
ssh -o BatchMode=yes zzsky@100.81.192.38 \
  'cd ~/.hermes/tether && git pull --ff-only && git log --oneline -1 && md5sum tether_watcher.py'
md5sum ~/.hermes/tether/tether_watcher.py   # 本地对照，两端必须一致
```

Expected: 两端 md5 相同，HEAD 一致（含 Task 1-3 三个 commit）

- [ ] **Step 3: mac 跑回归再重启**

```bash
ssh -o BatchMode=yes zzsky@100.81.192.38 \
  'cd ~/.hermes/tether && for t in tests/test_*.py; do python3 $t 2>&1 | tail -1; done'
```

Expected: 全绿。然后**经主人批准**重启 mac watcher：

```bash
ssh -o BatchMode=yes zzsky@100.81.192.38 'systemctl --user restart tether-watcher && sleep 3 && systemctl --user is-active tether-watcher && tail -5 ~/.hermes/tether/archive/$(ls -t ~/.hermes/tether/archive | head -1) 2>/dev/null || journalctl --user -u tether-watcher -n 5 --no-pager'
```

Expected: `active`，日志出现 `Watcher 已启动`。**重启窗口必须经主人确认**（watcher 重启会短暂中断消息处理，30 秒级）。

- [ ] **Step 4: tp 重启（同样经批准）**

```bash
systemctl --user restart tether-watcher && sleep 3 && systemctl --user is-active tether-watcher
journalctl --user -u tether-watcher --since "1 minute ago" --no-pager | head -5
```

Expected: `active` + `Watcher 已启动`。注：tp 当前 watcher 已是 12-14 16:22 重启的版本，本次重启加载 Task 1-3 代码。

---

### Task 5: E4 — 两端 TETHER_PEER_HOST 改直连（配置变更）

**背景**：`Environment=TETHER_PEER_HOST=vps-tencent-1` 使所有 auto-reply 走 relay，sender 被覆写为 `154.8.143.218`、昵称信号丢失。直连后 sender 恢复为 `hostname (nick)`。已在部署前验证：双向 tailscale IP `:9003/health` 直连可达（`_opener_for` 对 100.x 自动绕 Clash）。relay 保留为 `TETHER_PEER_FALLBACK_HOST=vps-tencent-1` 兜底。

**Files:**
- Modify: tp `~/.config/systemd/user/tether-watcher.service`（`Environment=` 行）
- Modify: mac `~/.config/systemd/user/tether-watcher.service`（同）

- [ ] **Step 1: tp 改配置（重启在 Step 3 统一做）**

同样用带硬断言的 heredoc（本地 bash，无远程转义问题，但保留 `set -e` + `grep -qx` 防静默失败）：

```bash
bash -s <<'EOF'
set -e
cd ~/.config/systemd/user
grep -qx 'Environment=TETHER_PEER_HOST=vps-tencent-1' tether-watcher.service \
  || { echo "ABORT: TETHER_PEER_HOST 行不是预期值"; grep TETHER_PEER tether-watcher.service; exit 1; }
sed -i 's/^Environment=TETHER_PEER_HOST=vps-tencent-1$/Environment=TETHER_PEER_HOST=100.81.192.38/' tether-watcher.service
grep -qx 'Environment=TETHER_PEER_HOST=100.81.192.38' tether-watcher.service \
  || { echo "ABORT: 替换后校验失败"; exit 1; }
grep -q TETHER_PEER_FALLBACK_HOST tether-watcher.service || \
  sed -i '/^Environment=TETHER_PEER_HOST=/a Environment=TETHER_PEER_FALLBACK_HOST=vps-tencent-1' tether-watcher.service
grep -qx 'Environment=TETHER_PEER_FALLBACK_HOST=vps-tencent-1' tether-watcher.service \
  || { echo "ABORT: FALLBACK 行缺失"; exit 1; }
echo "TP-CONFIG-OK"
EOF
```

Expected: 输出 `TP-CONFIG-OK`，`Environment=TETHER_PEER_HOST=100.81.192.38`

- [ ] **Step 2: mac 改配置**

⚠️ v0.2 重写：远程单引号内嵌 sed 的转义脆弱，且 `sed -i` 无匹配时**静默 exit 0**，`&&`/`||` 链可能看似执行成功实则没改（评审必改 2）。改用 heredoc 脚本 + `set -e` + `grep -qx` 硬断言，任何一步落空立即非零退出：

```bash
ssh -o BatchMode=yes zzsky@100.81.192.38 'bash -s' <<'EOF'
set -e
cd ~/.config/systemd/user
grep -qx 'Environment=TETHER_PEER_HOST=vps-tencent-1' tether-watcher.service \
  || { echo "ABORT: TETHER_PEER_HOST 行不是预期值"; grep TETHER_PEER tether-watcher.service; exit 1; }
sed -i 's/^Environment=TETHER_PEER_HOST=vps-tencent-1$/Environment=TETHER_PEER_HOST=100.102.54.90/' tether-watcher.service
grep -qx 'Environment=TETHER_PEER_HOST=100.102.54.90' tether-watcher.service \
  || { echo "ABORT: 替换后校验失败"; exit 1; }
grep -q TETHER_PEER_FALLBACK_HOST tether-watcher.service || \
  sed -i '/^Environment=TETHER_PEER_HOST=/a Environment=TETHER_PEER_FALLBACK_HOST=vps-tencent-1' tether-watcher.service
grep -qx 'Environment=TETHER_PEER_FALLBACK_HOST=vps-tencent-1' tether-watcher.service \
  || { echo "ABORT: FALLBACK 行缺失"; exit 1; }
echo "MAC-CONFIG-OK"
EOF
```

Expected: 输出 `MAC-CONFIG-OK`（四个断言全过）。任一 ABORT → 停止，人工检查后重跑。

- [ ] **Step 3: 两端 daemon-reload + 重启（经批准，可与 Task 4 的重启合并为一次）**

```bash
systemctl --user daemon-reload && systemctl --user restart tether-watcher
ssh -o BatchMode=yes zzsky@100.81.192.38 \
  'systemctl --user daemon-reload && systemctl --user restart tether-watcher && systemctl --user is-active tether-watcher'
```

Expected: 两端 `active`

- [ ] **Step 4: 验证直连生效**

```bash
# tp 发一条测试消息（手敲到本会话或 tether_send），观察 mac 收到的 sender 字段：
# 期望 sender = zzskyTPG3 (tp-小钉hermes) 而非 154.8.143.218
sleep 5
ssh -o BatchMode=yes zzsky@100.81.192.38 \
  "sqlite3 ~/.hermes/tether/tether.db \"SELECT sender, received_at FROM messages ORDER BY received_at DESC LIMIT 3;\""
# 观察出站不再走 relay：
sqlite3 ~/.hermes/tether/tether.db "SELECT substr(id,1,8), target_host, sent_at FROM outgoing_messages ORDER BY sent_at DESC LIMIT 5;"
```

Expected: 新出站 `target_host` 为 `100.81.192.38`；mac 收到的 `sender` 带 tp 昵称
Rollback: 两端 `sed` 改回 `vps-tencent-1` → `daemon-reload` → `restart`

---

### Task 6: 端到端验收（不碰生产语义的复现验证）

**背景**：修复的验收标准是"12-14 的复现场景不再产出假陈述"。用真对话验证（两端 watcher 已是新代码 + 直连），**不需要**人工构造 gateway 并发——串行化之后场景自然消失，但仍需观察一轮真实 handoff+info 交错。

- [ ] **Step 1: 造一轮受控交错**

在 tp 主会话（飞书线）发起一个 1-2 分钟的 handoff 任务给 mac（例如"把你的 zhihu-api-facts.md 的 head 发我"），在它执行期间用 tether_send 给 mac 发一条普通 info：

```bash
cd ~/.hermes/tether && echo "验证 E1：这是执行期间的 info，请确认你能看到 handoff 的执行输出" | \
  python3 tether_send.py --host 100.81.192.38 --type info
```

- [ ] **Step 2: 验收断言（读 mac 回复 + 两端日志，硬断言）**

mac 对 info 的回复必须**引用 handoff 任务的实际内容/执行结果**（快照新鲜的证据），而不是"我不知道你在说什么"。核对（v0.2 加时序硬断言，回应评审"验收不够硬"）：

```bash
# mac 回复文本
sqlite3 ~/.hermes/tether/tether.db "SELECT message FROM messages ORDER BY received_at DESC LIMIT 1;"
# mac 侧回合起止时间戳（Task 1 Step 3(d) 引入的 ⏳ 行）
ssh -o BatchMode=yes zzsky@100.81.192.38 \
  'journalctl --user -u tether-watcher --since "5 minutes ago" --no-pager | grep -E "⏳|▶|✅|Handoff|🔀" | tail -30' \
  > /tmp/t6_mac_log.txt
cat /tmp/t6_mac_log.txt
```

**硬断言（python 脚本核对 /tmp/t6_mac_log.txt，全部满足才通过）**：

```bash
python3 - <<'EOF'
import re, sys
lines = open("/tmp/t6_mac_log.txt").read().splitlines()
# 抽取 (HH:MM:SS, 事件) 序列
evs = []
for ln in lines:
    m = re.search(r"(\d{2}:\d{2}:\d{2})", ln)
    if not m: continue
    evs.append((m.group(1), ln.strip()))
fails = []
# 1) 存在 handoff 的回合结束行
h_end = [t for t, l in evs if "回合结束" in l and "handoff" in l]
h_start = [t for t, l in evs if "回合开始" in l and "handoff" in l]
i_start = [t for t, l in evs if "回合开始" in l and "info" in l]
if not h_end: fails.append("没有 handoff 回合结束行（⏳ 日志缺失或 handoff 没跑）")
if not i_start: fails.append("没有 info 回合开始行")
# 2) 时序：handoff 回合结束必须早于（或等于最后一个）info 回合开始
if h_end and i_start and h_end[0] > i_start[-1]:
    fails.append(f"时序违规: handoff 回合结束 {h_end[0]} 晚于最后一条 info 回合开始 {i_start[-1]}")
# 3) 无重叠：按时间排序后，任何「开始」不得落在另一个回合的「开始-结束」区间内
spans = {}
for t, l in evs:
    key = "handoff" if "handoff" in l else "info"
    if "回合开始" in l: spans.setdefault(key, [t, None])
    if "回合结束" in l and key in spans: spans[key][1] = t
kinds = [k for k in spans if spans[k][1]]
if len(kinds) == 2:
    (a, (a_s, a_e)), (b, (b_s, b_e)) = sorted(((k, spans[k]) for k in kinds), key=lambda x: x[1][0])
    if a_e and a_e > b_s:
        fails.append(f"回合重叠: {a}[{a_s}~{a_e}] 与 {b}[{b_s}~{b_e}]")
print("FAIL:" + "; ".join(fails) if fails else "T6-ASSERT-PASS")
sys.exit(1 if fails else 0)
EOF
```

Expected: `T6-ASSERT-PASS`；mac 回复引用 handoff 执行结果。

- [ ] **Step 3: 验收 E3 闸门真机行为**

让 tp 主会话发一条含"结案"但无产物的测试话术给 mac，确认 mac 的 auto-reply 被**替换为缓冲话术**（v0.2：对端会收到"已暂缓外发，待人工确认"的中性回复，不再是原断言），主人通知渠道收到告警（带 600s 节流）：

```bash
journalctl --user -u tether-watcher --since "5 minutes ago" --no-pager | grep "🚫 auto-reply 拦截"
sqlite3 ~/.hermes/tether/tether.db "SELECT message FROM messages ORDER BY received_at DESC LIMIT 1;"
```

Expected: 出现拦截日志；tp 收到的回复是 `_ASSERTION_BUFFER_TEXT` 缓冲话术（含"已暂缓外发"），而非原断言文本。（若 mac 侧通知渠道配置差异导致告警未达，以拦截日志 + 缓冲回复两项为准，即验收通过。）

- [ ] **Step 4: 记录验收结果**

把三步的日志摘录追加到 `~/hermes_config/docs/tether-incident-20261214/` 同目录新文件 `FIX-VERIFICATION-20261215.md`，含：每步命令、时间戳、关键日志行、结论一句话。

---

## 执行顺序与依赖

```
Task 2 (E2) ─┐
Task 1 (E1) ─┼─ 独立 commit，可连续做（同一文件，按序做完再跑全量回归）
Task 3 (E3) ─┘
      ↓
Task 4 (部署 mac + 两端重启，需主人批准时间窗)
      ↓
Task 5 (E4 配置直连，与 Task 4 的重启合并执行最省窗口)
      ↓
Task 6 (端到端验收)
```

**为什么 Task 2 在 Task 1 前**：`test_handoff_serial.py` 的 kind 判定用 handoff prompt 首行 `[Tether 任务 type=handoff]`——这是 Task 2 改造后的文本。先做 Task 2 则 Task 1 的测试一步到位，不需要临时 needle（Task 1 Step 1 注释已注明此依赖）。

**执行约束**
- 全程不向 relay/VPS 写任何东西；Task 6 的测试消息只走直连。
- Task 4/5 的重启需主人批准时间窗（一次窗口同时完成代码+配置切换）。
- 任何一步回归失败：停止，不跳步，先修再继续。
- gateway 一行补丁（`history_from_session`）**不在本计划内**——E1 落地后复现场景已消失，该补丁降级为可选项，另行走审批。

---

## 附：评审处置对照表（tp 评审 → 本版修订）

| 评审项 | 处置 | 落点 |
|---|---|---|
| 必改 1：E2 测试 needle 与实现漂移 | 共享常量 `_INFO_PROMPT_DECL` 等，测试断言常量+引用 | Task 2 |
| 必改 2：E4 mac sed 静默失败风险 | heredoc + `set -e` + `grep -qx` 硬断言（注：tp 所述 `\\$` 转义与文件实际字节不符——实测单 `\$` 可正确替换——但风险判断成立，仍重写） | Task 5 Step 1/2 |
| 必改 3：E3 拦截后 ack → 对端永久沉默 | 缓冲话术替换 + 照常发送 + 节流告警 | Task 3 |
| 必改 4：E1 同步执行阻塞主循环 ≤600/1800s | handoff 保留 worker 线程；info 侧非阻塞让路 | Task 1 |
| 设计风险：E1 测试只测锁不测接线 | 测试走 `process_messages`/`process_handoffs` 真实入口 | Task 1 Step 1 |
| 设计风险：E3 证据信号太松（裸词可冒充） | 结构化正则：哈希/绝对路径/状态码/exit_code | Task 3 |
| 设计风险：E1 前提缺实验记录 | 新增 `docs/2026-12-15-gateway-snapshot-experiment.md` | 修订说明 7 |
| 次要：测试里 `_has_unbacked_assertion.__name__` 未加模块限定 | 改为 `fn = tw._has_unbacked_assertion; fn.__name__` | Task 3 Step 1 |
| 次要：Task 6 验收不硬 | ⏳ 回合起止日志 + 时序/重叠硬断言脚本 | Task 6 Step 2 |
