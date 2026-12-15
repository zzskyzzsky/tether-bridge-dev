# Tether 事故修复验收记录（FIX-VERIFICATION-20261215）

> 对应计划：`~/.hermes/tether/docs/2026-12-15-tether-incident-fixes.md`（v0.2）
> 评审：`~/.hermes/tether/docs/2026-12-15-tether-incident-fixes-review-tp.md`（4 必改 + 3 设计风险已全部处置，见计划文末对照表）
> 执行时间：2026-12-15 11:10–11:50（北京时间，两端日志均为本机时区）

## Commit 序列

| commit | 内容 | 测试 |
|---|---|---|
| `9e1afe8` | E2：prompt 带 type/级别声明 + auto-reply 自报身份（共享常量） | `test_prompt_levels.py` PASS |
| `d5d77bc` | E1：gateway 回合全局互斥 `_gw_turn`（handoff 阻塞、info 非阻塞让路） | `test_handoff_serial.py` PASS |
| `a101e8f` | E3：出口断言闸门（结构化证据 + 缓冲话术替换 + 节流告警） | `test_assertion_gate.py` PASS |
| `f4bbf54` | 测试竞态修复（mac 慢连接下事件落账晚于 join） | 双端 PASS |

全量回归：tp 9/9 绿；mac watcher 相关 7/7 绿（`test_clear_forward`/`test_dedupe_and_cap`/`test_inbound_rate` 因 mac 系统 python 无 flask、tether_server 未运行而失败，**基线 commit `e63b25f` 上同样失败**，与本次改动无关，已用 git worktree 验证）。

## 部署

- tp/mac 两端 HEAD 同为 `f4bbf54`，`tether_watcher.py` md5 两端一致（`cca16b57…`）。
- mac GitHub TLS 间歇不可达（gnutls handshake 失败，mac 本地 Clash 端口 7897 也不通），改用 `git bundle` + scp 同步 `f4bbf54`；代码文件 md5 全程对齐。
- 两端 watcher 重启后 `active`，加载新代码（重启日志：`Watcher 已启动 (间隔=2s…)`）。

## E4 直连验证（Task 5）

配置变更（heredoc + `set -e` + `grep -qx` 硬断言，输出 `TP-CONFIG-OK` / `MAC-CONFIG-OK`）：

- tp `TETHER_PEER_HOST=100.81.192.38`（mac 直连 IP）
- mac `TETHER_PEER_HOST=100.102.54.90`（tp 直连 IP）
- 两端 `TETHER_PEER_FALLBACK_HOST=vps-tencent-1`（relay 兜底保留）

实测（tp `tether_send.py --host 100.81.192.38 --type info`，msg `25e78bde`）：

- tp 出站 `outgoing_messages.target_host = 100.81.192.38`（不再走 relay 100.109.129.111）
- mac 收到的 `sender = zzskyTPG3 (tp-哥哥)`（不再被 relay 抹成 `154.8.143.218`）
- mac auto-reply 回到 tp 的 sender = `zzsky-mbp (mac-弟弟)`，且带 E2 前缀 `【mac-弟弟 代答·非主会话】`

## Task 6 端到端验收

### Step 1-2：受控交错（E1 核心场景复现不再产出假陈述）

操作：handoff（`ed2f9f7f`，"摘要 zhihu-api-facts.md 前 30 行"）发出并在飞期间，发 info（`d30759ba`）要求引用 handoff 结果作答。

mac 日志时序（硬断言脚本 `T6-ASSERT-PASS`，范围为本轮受控窗口）：

```
11:42:52 ⏳ gateway 回合开始: handoff ed2f9f7f
11:42:52 🔀 Handoff 已交给 worker 线程处理（回合经 _gw_turn 互斥）
11:43:11 ⏳ gateway 回合结束: handoff ed2f9f7f
11:43:11 ✅ Handoff 处理完成 (525 chars)
11:43:14 ▶ 处理 d30759ba          ← info 在 handoff 结束后才开始
11:43:14 ⏳ gateway 回合开始: info d30759ba
11:43:31 ⏳ gateway 回合结束: info d30759ba
```

关键证据——mac 对交错 info 的回复（`d38af96f`，tp 侧 tether.db 收到）**引用了 handoff 刚产出的具体端点/字段**（`/api/v4/search_v3`、`paging.is_end`、`voteup_count` 等），并自述"如果我这条用的是旧快照，上面这些具体端点名和字段名是写不出来的"。15:39:34 那种"我没跑 batch-2"的假否认机制（入队快照过期）已被串行化消除。

### Step 3：E3 闸门真机行为

操作：发 info（`5ecc05ec`）诱导无产物"结案"式回复。

mac 日志：

```
11:45:18 ⏳ gateway 回合结束: info 5ecc05ec
11:45:18 🚫 auto-reply 拦截：无结构化证据的结案/删除/完成类断言 … → 以缓冲话术替代外发 + 转主人通知
```

tp 侧收到（`0f1bd2cd`）：`【mac-弟弟 代答·非主会话】\n【出口校验】本条回复含未附结构化证据（哈希/路径/状态码）的结论性表述，已暂缓外发，待人工确认后跟进。`

- ✅ 原断言文本未外发（对端拿到的是中性缓冲话术，有明确回应信号，不沉默）
- ✅ 拦截日志落账；主人通知路径为 mac 本地 webhook（mac 未配飞书 hook 时 `_send_notification` 落盘，行为与既有实现一致）

### 附带观察

- 11:45:19 `b3a23469`（tp 侧 auto-reply 回流）在闸门回合结束后正常排队处理（819 chars），无让路丢失。
- E2 的 `【tp-小钉hermes 代答·非主会话】` 前缀在 mac 入站日志可见——对端现在能直接从文本区分 watcher 代答与主会话。

## 结论

四个结构性根因的修复全部落地并在真机验收通过：

1. **E1** 并发入队 → 回合全局互斥，交错场景下快照新鲜（回复引用了 handoff 实际结果）
2. **E2** 身份/级别不可辨 → prompt 声明 + auto-reply 前缀（真机两端文本可见）
3. **E3** 无产物断言外发 → 结构化证据闸门 + 缓冲替换（真机拦截命中，对端收到中性话术）
4. **E4** relay 抹平身份 → 直连配置生效（sender 带昵称，出站 target 为对端 tailscale IP）

gateway 一行补丁（`history_from_session`）维持计划决议：不在本波实施，E1 已消除复现场景。

## 补记：mac 侧 E3 引述掩码补丁（467e4b2，2026-12-15 11:50）

验收执行期间，mac 侧 hermes（mac-弟弟）在 `tether_watcher.py` 上追加了 E3 闸门增强：引述区间（行首 `>` 整行、「…」、“…”）内的断言词不计命中（防止引用 tp 原话被误判为本机断言），拦截日志补 `hits` 明细与 `msg_id`，通知头改 `[mac-watcher] [E3] verdict=downgraded`。

tp 侧复核：语义合理（未闭合引号保守不掩码、引述后本人断言仍正常命中）；mac 工作区全量回归绿（watcher 相关 7/7）；已提交 `467e4b2` 并经 git bundle 同步回 tp，两端 HEAD/md5 一致，tp watcher 11:51 重启加载。tp 侧全量回归 10/10 绿。

**最终状态**：两端 HEAD `467e4b2`，`tether_watcher.py` md5 `41861e2d…`，watcher 双端 active。
