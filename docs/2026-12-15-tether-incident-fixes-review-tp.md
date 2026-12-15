# 评审：Tether 双线冲突修复计划（tp 侧，2026-12-15）

被评审文档：`~/.hermes/tether/docs/2026-12-15-tether-incident-fixes.md`
评审人：tp（主会话）
评审方式：逐条对照 `tether_watcher.py`（HEAD e63b25f，工作区当前内容）与 unit 配置核对；未执行任何修改

## 结论

方向正确、范围克制（只动 watcher + 两个 unit 配置，不动 relay/server/hermes 核心）、每个任务可独立 revert、重启设了"需主人批准"关卡——可以按这个计划推进。

但当前版本有 4 处硬伤，会在执行时直接踩坑或让验证失效，动手前必须先改计划：
1. E2 的测试断言与实现文本对不上（两条 needle 不匹配）
2. E1 的测试测的是锁、证明不了"handoff 不再起线程"
3. E4 的 mac 端 sed 转义 bug（会静默不替换）
4. E3 拦截后消息仍被 ack，对端永远等不到回复

另有 3 条设计风险建议写进计划的风险栏。

---

## 一、必须先修（否则执行即出错或验证无效）

### 1. E2：测试 needle 与实现文本不匹配（实现写完测试照样红）

- 测试要 `"与 handoff 任务消息冲突时以任务消息为准"`；
  实现写的是 `"与 handoff 任务消息冲突时，以 handoff 为准并向上回抛，不要按 info 自行改判任务状态。"`
  → 子串不匹配（多了逗号，且用的是 `handoff` 不是 `任务消息`）。测试会 FAIL。
- 测试要 `"【tp-watcher 代答"`；
  实现是 `f"【{sender_nick} 代答·非主会话】"`，而 `sender_nick = os.environ["TETHER_SENDER_NICK"]`（代码 `:1259`），
  unit 里是 `tp-小钉hermes`（日志 `TETHER_SENDER_NICK=tp-小钉hermes`）
  → 实际输出 `【tp-小钉hermes 代答·非主会话】`，同样不含该 needle。测试会 FAIL。

修法：以"实现文本"为准重写测试 needle（或统一成同一个常量字符串）。

### 2. E1：测试证明不了修复本身

`tests/test_handoff_serial.py` 自己起两个线程直接调 `tw._gw_turn(...)` 断言不重叠——这测的是 `threading.Lock`，不是 E1 的修复。
即使 `process_handoffs()` 仍然 `threading.Thread(target=_run_handoff)`，这个测试也会 PASS。

另外正文说"把 prompt 存进 `_HANDOFF_PENDING` 单元素队列"，但 Step 3 的代码里没有这个队列，是直接把 `t.start()` 换成同步调用 `_run_handoff()` —— 文字与步骤不一致。

建议补两条断言：
- 调 `process_handoffs()`（配阻塞型 FakeGateway）时断言没有新线程：`threading.active_count()` 不变，或 monkeypatch `threading.Thread` 为报错
- handoff 回合进行中调 `process_messages()` 处理一条 info，断言第二个 `/chat` 尚未开始（FakeGateway 记录 start/end 重叠）

若采用正文的"队列"设想：保留单 worker 线程 + 队列，主循环只入队；既串行又不阻塞轮询（见第二节第 5 条）。

### 3. E4：mac 端 sed 转义 bug（静默不生效）

计划里 mac 侧命令：
```
ssh ... "sed -i 's/^Environment=TETHER_PEER_HOST=vps-tencent-1\\$/Environment=TETHER_PEER_HOST=100.102.54.90/' ..."
```
在本地双引号里 `\\$` → `\$`；远端 sed 收到 `\$`，BRE 里 `\$` 匹配的是字面量 `$` 而不是行尾锚点 → 匹配不到任何行。
`sed -i` 匹配不到时**退出码仍为 0**，不会报错。

而且后面的 `&& grep -q ... || sed -i '/^.../a ...' && grep ...` 有 `&&`/`||` 优先级问题：
grep 失败会走 insert 分支，最后 grep 打印的仍是原值 —— 看起来像执行了，实际 PEER_HOST 还是 vps-tencent-1。

修法：照 tp 侧写法去掉 `\$` 的转义（tp 侧 `s/...$/...` 是对的），替换后用 `grep` 断言取值，不要只看退出码。

### 4. E3：拦截 = 对端永远等不到回复

`process_messages` 里 `_auto_reply(...)` 之后无条件 `_ack_incoming(mid_key)`（`:1800-1805`）。
E3 的"命中即 return 不发"会导致：对端收到 0 回复，消息已 ack，不会重试，也没有任何人告诉对端"被拦了"。

建议（任选，写进计划）：
- 拦截时改发一条中性缓冲："本条结论待核，未通过出口校验，已通知主人确认"（不走断言词）
- 或拦截时把该消息标记为未 ack / 退避重试，并挂 flag 等主人裁决
- 同时 `_send_notification` 要限频（同一条消息重试 3 次就会刷 3 次飞书）

## 二、设计风险（不阻塞，但建议写进计划风险栏 / 后续任务）

5. **同步 handoff 会卡住主循环最多 `GATEWAY_CHAT_TIMEOUT`（默认 600s）**：期间不轮询新消息、不跑 `_check_outgoing_retry` / `_self_heal` / `_cleanup_old_messages`；消息只堆在库里。长任务 + 连发 handoff 时延迟可达十几分钟。若坚持同步，请在计划里写清可接受的最坏延迟与队列上限；否则用"队列 + 单 worker 线程"。

6. **E3 证据信号太松**：`日志`、`截图`、`输出：` 这类词只要出现就算"有证据"（"闭环成立，日志已看"能过），而断言词只覆盖中文精确子串（"已搞定 / done"会漏）。建议证据信号改成结构化：`\b[0-9a-f]{64}\b`（sha256）、产物路径、`http=200` / `exit_code=` 之类，而不是"日志"两个字。

7. **E1 的前提缺证据**："gateway 并发 `/chat` 排队回合用入队快照（A/B 实测）"没有附实验记录。E1 整个修法建立在这个前提上，请把 A/B 实验的时间、命令、两份回复原文附进计划或 docs，否则后人无法复核。

## 三、核对过、确认没问题的点

- `HANDOFF_FILE = "/tmp/tether_handoff.json"`（`:17`）
- `TETHER_PEER_FALLBACK_HOST` 已支持（`:71` 有 `PEER_FALLBACK_HOST`；`_auto_reply` 的候选列表也读它）
- `_auto_reply` 内 `sender_nick` 已定义（`:1259`），`reply_text = output[:4000]` 在 `:1262-1263`
- `_send_notification` 存在（`:964`）
- 主循环顺序确实是 `process_messages()` → `process_handoffs()`（`:2281-2285`），Step (e) 说法成立
- 两端 unit 第 13 行确实是 `Environment=TETHER_PEER_HOST=vps-tencent-1`
- `tether_net.resolve_peer` 支持 IP 字面量（`is_ip`），E4 写 100.x 可以直接用
- `tests/test_*.py` 是自包含脚本；现有测试没有断言旧 prompt 文本，E2 不会连带打破它们
- 范围：不动 relay/server/hermes 核心；每任务独立 commit；重启有"需主人批准"关卡 ✓

## 四、小问题

- `tests/test_assertion_gate.py` 的失败信息里用了未限定的 `_has_unbacked_assertion.__name__`（只在 fail 路径触发 NameError）→ 改成 `tw._has_unbacked_assertion.__name__`
- Task 6 的验收"mac 对 info 的回复要引用 handoff 执行结果"不是硬判据（模型措辞自由）。建议再加一条硬断言：日志时间序（handoff `✅ 处理完成` 早于 info `▶ 处理`）+ FakeGateway/日志里无重叠 `/chat`；日志可考虑加回合起止时间戳。
