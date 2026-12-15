# gateway 入队快照 A/B 实验记录（2026-12-15）

> 用途：为修复计划 `2026-12-15-tether-incident-fixes.md` 的 E1（gateway 回合串行化）提供前提证据。tp 评审指出该前提此前只存在于会话记录里、没有落成文档，本文补上。

## 目的

验证 2026-12-14 事故的关键机制假设：gateway 对同一会话的并发 `/chat` 请求，**排队回合读取的是"入队时刻"的历史快照**，而不是"执行时刻"的最新会话历史。若是，则 handoff 执行期间落地的工具结果对晚入队的 info 回合不可见——这正是 15:39:34 mac 假否认（"我没跑 batch-2"）的产生机制。

## 方法

在 tp 本机 gateway（`127.0.0.1:8642`）上用临时测试会话做 A/B 对照：

- 会话：`zz-review-t1a` … `zz-review-t*f`（一批短名测试会话，均已清理，见下"清理"）
- **写入阶段**：向会话注入一条带唯一标记的事实（`ZMARK-8823-RESULT`），确认它已进入会话历史（GET 会话可见）。
- **A 组**：`POST /api/sessions/{id}/chat`，在第一条回合尚未结束时立刻入队第二条回合（并发排队），问"会话里有没有 ZMARK"。
- **B 组**：同样并发，但走 `POST /v1/chat/completions` + `X-Hermes-Session-Id` 头，问同一问题。
- **C 组**：A 组路径加 body 参数 `"history_from_session": true`，验证文档暗示的开关是否有效。

## 结果

| 组 | 路径 | 排队回合能否看到晚写入的标记 |
|---|---|---|
| A | `/api/sessions/{id}/chat`（watcher 实际使用的路径） | **不能**。回复"看不到"/否认存在 |
| B | `/v1/chat/completions` + `X-Hermes-Session-Id` | **能**。回复"能看到，内容是 ZMARK-8823-RESULT" |
| C | A 路径 + body `history_from_session: true` | **不能**。与 A 相同 |

C 组排除了"传个参数就能修"的最省路径。

## 代码依据（gateway 源码，/tmp/hermes-agent-1.0.1）

- `gateway/platforms/api_server.py:3598`：`_run_agent(..., history_from_session: bool = False)` —— 默认 False，即入队快照模式。
- `gateway/session_api_turn.py:173`：`'history': None if kwargs.get('history_from_session') else kwargs['conversation_history']` —— 非 None 时把**当时的**会话历史序列化进 admission payload，执行时不再重读会话。
- `gateway/run_turn_runner.py:995-1005`：`_load_turn_history` 优先采用内联 `api['history']` 快照。
- `gateway/platforms/api_server.py:2822`：`_prepare_session_chat` 构造 `run_kwargs` 时不读 body 的 `history_from_session` —— 解释了 C 组为何无效（body 参数被忽略）。

## 附带验证（同一批实验）

- 会话创建 201 / DELETE 200 / GET 404 / 同名重建 409（墓碑机制，防止同名会话残留旧历史）。
- 结论：watcher 侧唯一可靠的纯本地修法是**让并发入队不发生**（所有 gateway 回合串行化）——即 E1。`/v1/chat/completions` 路径虽然行为正确，但 watcher 的会话管理、重试、重置逻辑全部绑定在 `/api/sessions/{id}/chat` 上，切换路径不属于最小改动。

## 清理

全部测试会话已 DELETE（验证 404 + 同名重建 409 确认墓碑生效），未向对端或 relay 发送任何消息。
