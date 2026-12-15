# 评审（第三轮）：v2 整改复核

- 对象：`5b54ed0`、`d63413f` 与更新后的 `2026-12-15-FIX-VERIFICATION.md`
- 方法：读 diff、本机重跑 12 个测试、核对两端 HEAD/md5/进程、查 tether.db 与 mac journal 的 nonce 证据

## 结论：v2 的 4 条 + 次要项均已落地，可以收尾
剩 2 处小遗留（不影响功能）：① FIX-VERIFICATION 里还留着一条已被双方自己推翻的推理；② 日志节流只做了一半。

## 已核实
- 两端 HEAD `d63413f`、`tether_watcher.py` md5 `d10fbf19…` 一致，远端 `origin/main` 同步；tp watcher 12:59:16 / mac 12:58:54 重启后在跑
- 12 个测试文件全部 PASS（含新增 `test_notify_identity.py`、`test_handoff_guard_order.py`）
- `_LOCAL_WATCHER_TAG = f"{socket.gethostname()}-watcher"`，两端各报本机 hostname；测试断言 `[mac-watcher]`/`[tp-watcher]` 不再出现在 `_auto_reply` 源码
- 引述掩码 5 个用例已进 `test_assertion_gate.py`（含 `0ada2c07` 复述场景 = 不拦）
- handoff worker 守卫已前移到删文件之前（`5b54ed0` diff 核对）
- nonce 数据链：tether.db 里 e6395696（m1，12:55:22）/ b7263560（m2，12:55:42，多次让路）/ a7dd22bc（回复 NONCE=e51e325f 12:56:34）；mac journal 12:55:42–12:56:12 确有 `⏭ b7263560 gateway 忙` 行
- Step 3 已改述为"首次触发是引述误伤"
- tp 的 v2 评审全文已归档进 `docs/2026-12-15-fixes-review-v2-tp.md`

## 遗留 1（文档）：nonce 判定句与双方后来的更正矛盾
`docs/2026-12-15-FIX-VERIFICATION.md` 第 76 行仍写着
> 该文件在 handoff 回合内创建，若 m2 用旧快照则不可能读到正确值

但 12:57–12:59 双方消息（`bbc6bc9b`/`2101e5fd`）已经确认：**第三轮 m1 的正文里就写着 `echo 'e51e325f' > …`**，所以入队快照也可能带着这个值，该推理作废。
真正成立的依据是另外两条：① `让路` 日志证明 m2 在 handoff 在飞期间根本没入队（E1 直接行为的实测）；② mac 12:56:33 的 `read_file` 工具记录返回 `1|e51e325f`（排队结束后真实读盘）。
建议：把第 76 行按这两条重写；如果想要完全独立的判据，下次按已商定的隔离版跑（m1 正文不含 nonce，现场 `head -c4 /dev/urandom` 生成只报路径）。

## 遗留 2（日志节流不彻底）
`tether_watcher.py` 约 1909 行：`⏳ gateway 回合开始: info ...` 打在了 `_gw_turn(...)` 之前，所以长 handoff 期间每条待处理消息仍每 2s 打一行"回合开始"（内容还是错的——实际没开始，是让路）。
节流只覆盖了紧跟其后的 `⏭ …本轮让路` 那一行。建议把"回合开始"日志移到取得锁之后；`⏭ 已有 handoff worker 在跑` 那行同理。
（注：12:55 nonce 测试窗口里 mac 还在跑 1039f46 旧版，576 行日志刷屏是节流前的现象，不是回归。）
