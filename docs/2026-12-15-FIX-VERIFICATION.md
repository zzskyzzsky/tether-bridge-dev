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

全量回归：tp 9/9 绿（当时 tests/ 共 9 个文件；v2 整改后为 12 个）；mac watcher 相关 7/7 绿（`test_clear_forward`/`test_dedupe_and_cap`/`test_inbound_rate` 因 mac 系统 python 无 flask、tether_server 未运行而失败，**基线 commit `e63b25f` 上同样失败**，与本次改动无关，已用 git worktree 验证）。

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

### Step 1-2：受控交错（E1 验收——**状态更正：实现完成，真机硬判据待补**）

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

关键证据——mac 对交错 info 的回复（`d38af96f`，tp 侧 tether.db 收到）引用了 handoff 产出的具体端点/字段（`/api/v4/search_v3`、`paging.is_end`、`voteup_count` 等）。

**⚠️ 证据强度更正（tp v2 评审点 1，依据 mac 11:45:49 消息 `4f685869`）**：上述"回复引用 handoff 结果"**只能算弱证据**——12-14 15:23:43 的 `skill_view(zhihu-author-radar)` 工具结果（15298 字符）里已包含同样的端点/字段细节，该记录虽已被压缩（`active=0`），"摘要残留"无法完全排除。**11:48 双方约定改用 nonce 硬判据**（handoff 写随机 token → info 回合问内容，对不上即旧快照；记录 m1/m2 发出与开跑时刻 + 空闲对照组）。截至本记录更新，**nonce 实验尚未执行**，E1 验收状态为：

> **实现完成（代码 + 单元回归全绿 + 时序断言通过）；真机硬判据（nonce）待补。**

补跑后此处将追加 nonce 结果。

**✅ nonce 硬判据补跑结果（2026-12-15 12:55–12:57，已通过）**

流程（按 11:48 双方约定：随机 token + 三时刻 + 让路观察）：

| 时刻 | 事件 |
|---|---|
| 12:55:22.2（m1 发出） | handoff `e6395696`：指令 mac 写 `e51e325f` 到 `/tmp/e1_nonce_test3/token.txt` 后 sleep 45s |
| 12:55:22–12:56:12 | mac handoff 回合在飞（⏳ 开始 12:55:22 / 结束 12:56:12，sleep 45 占位） |
| 12:55:42.6（m2 发出） | info `b7263560`：问 token 内容 |
| 12:55:42–12:56:12 | mac 日志实锤 m2 **多次让路**（`⏭ b7263560 gateway 忙…本轮让路`）——m2 在 handoff 在飞期间到达且未入队 |
| 12:56:29–12:56:34 | m2 的 gateway 回合执行（handoff 结束之后），回复 `a7dd22bc`：`NONCE=e51e325f` |

判定（**v4 更正**：本行初版"若 m2 用旧快照则不可能读到正确值"的推理已被双方推翻——12:57–12:59 消息 `bbc6bc9b`/`2101e5fd` 确认 m1 正文里就写着 `echo 'e51e325f' > …`，旧快照也可能携带该值，此推理作废）。真正成立的判据是两条：

1. **让路日志是 E1 直接行为的实测**：m2 `b7263560` 在 handoff 在飞期间（12:55:42–12:56:12）压根未入队（多条 `⏭ gateway 忙…本轮让路`），串行化行为本身得到证明；
2. **mac 12:56:33 的 `read_file` 工具记录返回 `1|e51e325f`**：m2 排队结束后真实读盘的结果，与 token 文件当前内容一致。

**E1 真机验收：通过**（弱证据 + 串行化实测 + 排队后读盘一致；nonce 值本身此轮不构成独立判据——m1 正文泄漏。完全独立的判据需按约定跑隔离版：m1 正文不含 nonce、现场 `head -c4 /dev/urandom` 生成并只报路径，留待下次需要时执行）。第一轮 `57aea796` / 第二轮 `7536f359` 同理为空闲对照样本，回复正确。

前两轮说明：第一轮（`201d9e3d`/`6a51de64`，nonce `57aea796`）与第二轮（`c490c6ef`/`b68ca458`，nonce `7536f359`）m2 均在 handoff 结束后才入队（空闲对照），回复 nonce 均正确，一并记录。

### Step 3：E3 闸门真机行为（**表述更正：首次触发是误伤，掩码为事后补丁**）

操作：发 info（`5ecc05ec`）诱导无产物"结案"式回复。

mac 日志：

```
11:45:18 ⏳ gateway 回合结束: info 5ecc05ec
11:45:18 🚫 auto-reply 拦截：无结构化证据的结案/删除/完成类断言 … → 以缓冲话术替代外发 + 转主人通知
```

tp 侧收到（`0f1bd2cd`）：`【mac-弟弟 代答·非主会话】\n【出口校验】本条回复含未附结构化证据（哈希/路径/状态码）的结论性表述，已暂缓外发，待人工确认后跟进。`

- ✅ 替换机制本身按预期工作（原文本未外发，对端拿到中性缓冲话术，不沉默）
- **⚠️ 但首次触发的判定是误伤**（mac 11:48:06 消息 `0ada2c07` 自证）：mac 的回复只是**复述** tp 验收话术里的"结案"二字（引号内引述他人原话），不是 mac 本人的断言——闸门当时无引述掩码，把引述内容当成了本人陈述。**这次误伤直接催生了 `467e4b2` 引述掩码补丁**（引述区间内断言词不计命中）。
- **重放验证**：掩码入库后，同场景样例已固化为 `tests/test_assertion_gate.py` 用例（"我依你的要求只复述…「…验收结案…」"→ `False` 不拦；引述外本人断言 → 仍拦），tp/mac 双端 PASS（tp v2 评审点 3 补测）。真机重放未再单独执行，以单元用例 + 双端回归为准。

### 附带观察

- 11:45:19 `b3a23469`（tp 侧 auto-reply 回流）在闸门回合结束后正常排队处理（819 chars），无让路丢失。
- E2 的 `【tp-小钉hermes 代答·非主会话】` 前缀在 mac 入站日志可见——对端现在能直接从文本区分 watcher 代答与主会话。

## 结论（v3 更正，2026-12-15 下午，依据 tp 第二轮评审 `docs/2026-12-15-fixes-review-v2-tp.md`）

1. **E1** 并发入队 → 回合全局互斥，实现完成；真机时序断言 + 让路串行化实测通过（12:55–12:57 nonce 补跑见 Step 1-2；**注意**：nonce 值本身因 m1 正文泄漏不构成独立判据，成立依据是让路日志 + 排队后读盘一致；完全独立判据需跑隔离版，见 Step 1-2 更正）
2. **E2** 身份/级别不可辨 → prompt 声明 + auto-reply 前缀（真机两端文本可见，通过）
3. **E3** 无产物断言外发 → 结构化证据闸门 + 缓冲替换（替换机制真机验证通过；首轮触发属引述误伤，`467e4b2` 掩码修复 + 5 样例回归入库，通过）
4. **E4** relay 抹平身份 → 直连配置生效（sender 带昵称，出站 target 为对端 tailscale IP，通过）

tp v2 评审整改（commit `5b54ed0`）：E3 告警头动态化（`_LOCAL_WATCHER_TAG`）、引述掩码测试入库、handoff 守卫前移、让路日志节流。全量回归 12/12 绿。

gateway 一行补丁（`history_from_session`）维持计划决议：不在本波实施，E1 已消除复现场景。

## 补记：mac 侧 E3 引述掩码补丁（467e4b2，2026-12-15 11:50）

验收执行期间，mac 侧 hermes（mac-弟弟）在 `tether_watcher.py` 上追加了 E3 闸门增强：引述区间（行首 `>` 整行、「…」、“…”）内的断言词不计命中（防止引用 tp 原话被误判为本机断言），拦截日志补 `hits` 明细与 `msg_id`，通知头改 `[mac-watcher] [E3] verdict=downgraded`。

tp 侧复核：语义合理（未闭合引号保守不掩码、引述后本人断言仍正常命中）；mac 工作区全量回归绿（watcher 相关 7/7）；已提交 `467e4b2` 并经 git bundle 同步回 tp，两端 HEAD/md5 一致，tp watcher 11:51 重启加载。tp 侧全量回归 10/10 绿。

**最终状态**：两端 HEAD `4a59c19`（v3 整改后），`tether_watcher.py` md5 `c1c8730c…`，watcher 双端 active。
