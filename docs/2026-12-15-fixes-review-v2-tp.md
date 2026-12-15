# 评审（第二轮）：tether 事故修复 E1–E4 落地结果

- 评审时间：2026-12-15
- 评审对象：`docs/2026-12-15-tether-incident-fixes.md`(v0.2)、`docs/2026-12-15-FIX-VERIFICATION.md`、`docs/2026-12-15-gateway-snapshot-experiment.md`，以及仓库 HEAD `1039f46` 的实际代码与两端运行状态
- 评审方法：读文档 + 读 diff（`9e1afe8`/`d5d77bc`/`a101e8f`/`467e4b2`）+ 本机重跑测试 + 查两端 unit 与 tether.db 实况

## 结论

四个结构性根因都有对应的代码改动，改动集中在 watcher 一层、每个任务独立 commit、可 revert；E4 配置直连已生效、A/B 实验补齐了 E1 的前提证据、上一轮评审的 4 个必改都落实了。**可以接受这批修复，但有 4 处需要补课/更正**，其中第 1 条关系到"E1 到底修没修好"能否被证明。

## 已核实（本机复核，非引用文档）

1. 版本一致：两端 HEAD `1039f46`，`tether_watcher.py` md5 `41861e2d8634e3ca9e7557bd50bf5b3d`，与验收记录一致；tp watcher 11:51:20 重启、active（pid 98996），mac watcher active
2. E4 生效：tp `TETHER_PEER_HOST=100.81.192.38` / mac `=100.102.54.90`，两端均保留 `TETHER_PEER_FALLBACK_HOST=vps-tencent-1`；tp 最近出站 `target_host=100.81.192.38`（不再经 relay）；入站 `sender=zzsky-mbp (mac-弟弟)`（昵称恢复，不再是 VPS IP）
3. 测试：`tests/test_*.py` 10 个文件全绿（含新增 `test_handoff_serial.py` / `test_prompt_levels.py` / `test_assertion_gate.py`）；读 `test_handoff_serial.py` 确认它走 `process_handoffs()` + `process_messages()` 真实入口，并用假 gateway 记录起止时间断言不并发（不是只测锁）
4. E2 的共享常量 `_INFO_PROMPT_DECL`/`_HANDOFF_PROMPT_DECL`/`_AUTOREPLY_PREFIX_TMPL` 在代码里确实被 prompt 与 auto-reply 引用；真机入站消息带 `【mac-弟弟 代答·非主会话】` 前缀
5. E1 实现与 v0.2 描述一致：全局 `_GW_TURN_LOCK`；handoff 线程 `_gw_turn(blocking=True)`、info 路径 `blocking=False` 拿不到就 `continue`（不 ack、不记失败）；`_HANDOFF_WORKER_RUNNING` 单 worker 守卫
6. A/B 实验文档成立：A 组走 `/api/sessions/{id}/chat` 排队回合读入队快照、B 组 `/v1/chat/completions` 正常、C 组 `history_from_session` body 参数被忽略 —— 三条结论有源码行号支撑，E1"只能串行化"的推断站得住

## 需要补课 / 更正（按严重度）

### 1. E1 的"真机验收通过"证据是弱的，硬判据（nonce）还没跑

`FIX-VERIFICATION.md` 写"E1 交错场景下快照新鲜（回复引用了 handoff 实际结果）→ 通过"。
但 tether.db 里 11:45:49 的 mac 自己发来的消息（`4f685869`）说：

> 我查了 state.db，确认你的怀疑有根据——**E1 这次只能算弱证据，不能作为关键判据**……12-14 15:23:43 有一条 `skill_view(zhihu-author-radar)` 的工具结果（15298 字符）里**已经包含** `questions/{qid}/answers`、`paging.totals`、`is_end`、`x-zse-96` 这些细节……虽然那条记录 `active=0`（已被压缩），「此前曾进过会话、摘要可能残留」这条没有完全排除。

11:48:42 的另一条（`c70b6327`）双方约定改用 nonce 硬判据：handoff 回合里生成随机 token 写文件、info 回合问内容，对不上就是旧快照；并要求记录三个时刻（m1/m2 发出时间、m2 开跑时间）+ 空闲对照组。

**截至目前，nonce 实验没有跑**（tether.db 里没有任何 nonce/e1_ 相关消息，最后一条 11:48:45）。
建议：要么补跑 nonce 测试并把结果写进 FIX-VERIFICATION，要么把 E1 的验收状态改成"实现完成、真机硬判据待补"。现在文档这么写会被后来者当成已实锤。

### 2. 共享代码里硬编码了 `[mac-watcher]`

`tether_watcher.py:1369`（mac 的 467e4b2 引入）：

```
f"[mac-watcher] [E3] verdict=downgraded rule=E3.v2 matched={hits} "
```

这条改动把原先写错的 `[tp-watcher]` 改成了 `[mac-watcher]`（mac 自己说明"这行是从对端抄过来的残留"）。但 `tether_watcher.py` 是两端共用的同一份文件 —— 所以 **tp 侧触发的 E3 告警现在会自称 `[mac-watcher]`**。
建议改为 `f"[{hostname}-watcher]"` 或复用 `sender_nick` / `TETHER_SENDER_NICK`，两端各自显示真实身份。

### 3. 引述掩码（467e4b2）没有单元测试入库

`tests/` 下 10 个文件里搜不到 `_quote_mask_spans` / `_assertion_hits`；mac 只在本地手跑了 5 个样例（复述/纯断言/>引用/混合/带证据）。这一段正是刚被实锤误伤后补的补丁，却没有回归测试保护。
建议把那 5 个样例落成 `tests/test_assertion_gate.py` 的用例（至少：复述不拦、纯断言拦、交叉引用仍拦、带 sha256 放行）。

### 4. FIX-VERIFICATION 的 Step 3 需要如实改述

文档写"操作：发 info（5ecc05ec）诱导无产物'结案'式回复 → 🚫 拦截 → 对端收到缓冲话术"，读起来像一次成功的正确拦截。
实际（mac 自己 11:48:06 的消息 `0ada2c07`）：被拦的是 mac **复述** tp 那条验收消息里的"结案"二字 —— **是误伤**，正是这次误伤催生了引述掩码补丁。
建议在 Step 3 注明"首次触发是误伤（引号复述），随后补了引述掩码；拦截机制本身按预期把文本换成了缓冲话术"，并补一条"误伤修复后重放不再拦"的验证记录。

## 次要问题（不阻塞）

- **handoff 文件先删后判 guard**：`process_handoffs()` 在 `:2047` 删除 HANDOFF_FILE，`:2069` 才判 `_HANDOFF_WORKER_RUNNING`；若 worker 运行期间又有新 handoff 到达，文件会被删掉而本轮直接 return，靠"未 ack + worker 结束时的 `_recover_next_handoff()`"兜底。不会丢，但会静默延迟、日志里也看不出这次"跳过"是被丢弃后恢复的。建议把守卫判断移到删文件之前。
- **让路日志会很吵**：info 路径每轮（2s）会打 `▶ 处理 <mid>` + `⏭ gateway 忙…本轮让路` 两行；mac 侧 `GATEWAY_CHAT_TIMEOUT=1800`，一个长 handoff 期间每个待处理信息会刷 ~1800 行/条。建议对这两行用 `_should_log_skip()` 节流。
- **E3 断言词表偏宽**：`已删`/`删了`/`搞定`/`已清掉` 等词在日常汇报里很常见（例如"临时文件已删"），无结构化证据时会直接把整条回复替换成缓冲话术；`_BUFFER_WORDS` 里的"可能"又会整条放行。建议至少统计拦截次数与误伤率（日志已有 `hits=`，可汇总），必要时给"文件清理类"一个更窄的判定。
- 文档说"tp 9/9 绿"，当前 `tests/` 是 10 个文件（全绿），小笔误。

## 建议的下一步

1. 补 nonce 硬判据（一次就够，约 10 分钟）：handoff 里 `echo $RANDOM$RANDOM > /tmp/e1_nonce.txt`，info 回合问"这个文件里写了什么"，同时记录 m1/m2 发出与 m2 开跑时间 + 空闲对照组
2. 修 `[mac-watcher]` 硬编码，一行改动
3. 把引述掩码 5 个样例写进 `tests/test_assertion_gate.py`
4. 改 FIX-VERIFICATION 的 Step 3 表述 + 补 nonce 结果
