#!/home/zzsky/.hermes/tether/venv/bin/python3
""""
Tether Watcher — 事件驱动消息处理器
2 秒轮询 /messages?ack=0 获取待处理消息（拉取时不标记，处理成功后才 ack）+ 监控 handoff 文件。
处理完消息后自动将 agent 的回复 POST 回对方 Tether，无需 agent 手动执行命令。

独立于 tether_server.py 运行，没有耦合。
"""
import json, os, re, resource, subprocess, sys, threading, time, urllib.error, urllib.request, uuid
from datetime import datetime, timezone

# 设置本机请求绕过 HTTP 代理（MacBook 上可能配了 Clash 环境变量）
os.environ.setdefault("NO_PROXY", "127.0.0.1,localhost")
os.environ.setdefault("no_proxy", "127.0.0.1,localhost")

NOTIFY_FILE = "/tmp/tether_notify.json"
HANDOFF_FILE = "/tmp/tether_handoff.json"
HEARTBEAT_FILE = "/tmp/tether_watcher_heartbeat.json"
GATEWAY_URL = os.environ.get("GATEWAY_URL", "http://127.0.0.1:8642")
_SESSION_BASE = "tether-watcher"
SESSION_STATE_FILE = (os.environ.get("TETHER_SESSION_STATE")
                      or os.path.join(os.path.dirname(os.path.abspath(__file__)), ".gw_session.json"))


def _load_session_name():
    """从状态文件读当前会话名；没有就回默认基名（兼容升级前的写死值）。"""
    try:
        with open(SESSION_STATE_FILE) as f:
            name = (json.load(f).get("active") or "").strip()
        if name and re.fullmatch(r"[A-Za-z0-9._-]{1,64}", name):
            return name
    except Exception:
        pass
    return _SESSION_BASE


def _persist_session_name(name):
    try:
        tmp = SESSION_STATE_FILE + ".tmp"
        with open(tmp, "w") as f:
            json.dump({"active": name, "updated_at": datetime.now(timezone.utc).isoformat()}, f)
        os.replace(tmp, SESSION_STATE_FILE)
    except Exception as e:
        log(f"⚠️ 会话名持久化失败: {str(e)[:60]}")


GATEWAY_SESSION = _load_session_name()
# 上下文膨胀会把每轮 LLM 往返拖到 30s 级（2026-10-23 实测：418 条消息 / 单次 prompt
# 34 万 token → 一条消息里 7~10 次工具调用累计 5~6 分钟，超过旧的 300s 超时 →
# 记 llm 失败 → 重试叠加 → 连续失败告警）。会话超阈值就归档并重建同名会话。
GATEWAY_SESSION_MAX_MESSAGES = 240
# 单条消息的处理上限。旧值 300s 在大上下文下必超时；正常（重置后）一条 1 分钟内结束。
# ⚠️ 2026-12-11 mac 实测根因：多工具长回合（十几步工具调用）合法地超 600s →
# watcher 判 llm 失败 → 60s 后重试同一条 → 同一段正文被重新投给 agent，每次一整轮 LLM
# （当天 3.14.6 正文因此收到 3 次）。所以窗口/长任务期用 drop-in 抬到 1800：
#   Environment=GATEWAY_CHAT_TIMEOUT=1800   （改完必须重启 tether-watcher 才生效）
GATEWAY_CHAT_TIMEOUT = int(os.environ.get("GATEWAY_CHAT_TIMEOUT", "600"))
# 已确认存在的 gateway 会话名（主会话 + 重试会话 -r{n}），避免每次调用重复 POST 建会话
_ENSURED_GW_SESSIONS = set()
GATEWAY_ARCHIVE_DIR = os.path.join(os.path.dirname(os.path.abspath(__file__)), "archive")
GATEWAY_API_KEY = ""
HANDOFF_RESULT_FILE = "/tmp/tether_handoff_result.json"
POLL_INTERVAL = 2

# 同行 Tether 地址（对方 Hermes 实例，用于自动回复）
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import tether_net  # noqa: E402  主机名→Tailscale IP（MagicDNS 已失效，见 tether_net 文档）

PEER_HOST = tether_net.resolve_peer(os.environ.get("TETHER_PEER_HOST", ""))
PEER_PORT = int(os.environ.get("TETHER_PEER_PORT", "9003"))
PEER_FALLBACK_HOST = tether_net.resolve_peer(os.environ.get("TETHER_PEER_FALLBACK_HOST", ""))
TETHER_URL = f"http://127.0.0.1:{PEER_PORT}"

# host -> 短名映射（target_nick：mac/tp）
_HOST_TO_NICK_SHORT = {
    "zzsky-mbp": "mac",
    "zzskytpg3": "tp",
    "100.102.54.90": "tp",  # TP Tailscale IP
    "154.8.143.218": "tp",   # VPS relay -> tp
}

# host -> 全名映射（local_nick：tp-哥哥/mac-弟弟）
_HOST_TO_NICK_FULL = {
    "zzsky-mbp": "mac-弟弟",
    "zzskytpg3": "tp-哥哥",
    "154.8.143.218": "tp-哥哥",  # VPS relay -> tp-哥哥
}


def _get_nick(host):
    """从映射获取指定主机的短名（mac/tp），用于 target_nick"""
    if not host:
        return host
    host_lower = host.lower()
    for h, n in _HOST_TO_NICK_SHORT.items():
        if h == host_lower:
            return n
    peer_nick = os.environ.get("TETHER_PEER_NICK", "")
    if PEER_HOST and host == PEER_HOST and peer_nick:
        return peer_nick
    return host


def _get_full_nick(host):
    """从映射获取指定主机的全名（tp-哥哥/mac-弟弟），用于 local_nick"""
    if not host:
        return host
    host_lower = host.lower()
    for h, n in _HOST_TO_NICK_FULL.items():
        if h == host_lower:
            return n
    return host


def _get_peer_nick():
    """获取对端短名（mac/tp），用于唤醒消息"""
    local = __import__("socket").gethostname().lower()
    for h, n in _HOST_TO_NICK_SHORT.items():
        if h != local:
            return n
    # fallback：从环境变量获取
    return os.environ.get("TETHER_PEER_NICK", "对方")


def _local_nick():
    """本机短名（tp/mac）——所有推送/通知的消息头部必须标出发送方角色

    主人 2026-09-15 要求：pusher-bot 推给他的消息头部必须明确写 tp 或 mac，
    否则两端来回推送时他分不清是哪台机器发的。
    """
    host = __import__("socket").gethostname()
    n = _get_nick(host)
    if n and n != host:
        return n
    sn = os.environ.get("TETHER_SENDER_NICK", "")
    if sn:
        return sn.split("-")[0]
    return "unknown"

# 从环境变量或 ~/.hermes/.env 读取 Gateway API Key + DingTalk Webhook URL
API_KEY_ENV = os.environ.get("API_SERVER_KEY", "")
GATEWAY_API_KEY = API_KEY_ENV.strip() if API_KEY_ENV else ""

DINGTALK_WEBHOOK_URL = os.environ.get("DINGTALK_WEBHOOK_URL", "")
NOTIFY_WEBHOOK_URL = os.environ.get("NOTIFY_WEBHOOK_URL", "")

_env_path = os.path.expanduser("~/.hermes/.env")
if os.path.isfile(_env_path):
    try:
        with open(_env_path) as f:
            for line in f:
                line = line.strip()
                if line.startswith("API_SERVER_KEY=") and not GATEWAY_API_KEY:
                    GATEWAY_API_KEY = line.split("=", 1)[1].strip()
                elif line.startswith("DINGTALK_WEBHOOK_URL=") and not DINGTALK_WEBHOOK_URL:
                    DINGTALK_WEBHOOK_URL = line.split("=", 1)[1].strip()
                elif line.startswith("NOTIFY_WEBHOOK_URL=") and not NOTIFY_WEBHOOK_URL:
                    NOTIFY_WEBHOOK_URL = line.split("=", 1)[1].strip()
    except Exception:
        pass

def _limit_memory():
    """限制子进程内存上限为 2GB，防止 OOM 拖垮整个机器"""
    try:
        resource.setrlimit(resource.RLIMIT_AS, (2*1024**3, 2*1024**3))
    except (resource.error, ValueError, AttributeError):
        pass  # 某些系统不支持，静默跳过


# 自愈巡检计数器：连续失败次数超过阈值只打 WARN，不主动重启 watcher
_last_restart_time = 0.0
_SELF_HEAL_INTERVAL = 15  # 每15秒检查一次 tether 健康

# DingTalk 通知桥
_DINGTALK_DEDUP_CACHE = {}  # content_hash -> timestamp
_DINGTALK_DEDUP_SECS = 30
DINGTALK_LOG_ONLY = False  # 正式通知，真实 POST 到钉钉群

# 飞书/通用 Webhook 通知：NOTIFY_WEBHOOK_URL 优先，兼容 DINGTALK
if not NOTIFY_WEBHOOK_URL and DINGTALK_WEBHOOK_URL:
    NOTIFY_WEBHOOK_URL = DINGTALK_WEBHOOK_URL

# 出站噪音治理（见 _auto_reply）：占位符 / 纯确认文本一律不转发
# ⚠️ 必须按内容判定 —— DEDUP_SECONDS 只拦"30 秒内相同内容"，
# 挡不住间隔 >30s 的周期性纯确认语（mac 侧实测 10 条、tp 侧 12 条占位符）
_AUTO_REPLY_PLACEHOLDERS = {
    "（不产生任何输出）", "(不产生任何输出)", "不产生任何输出",
    "[SKIP]", "NO_REPLY", "[NO_REPLY]",
    "（无输出）", "(无输出)", "无输出", "NO OUTPUT",
    "（空）", "(空)", "空",   # 2026-11-24: 对端模型常用「（空）」表示无内容，实测未收录时会连发空轮、每条烧一整轮
}
# 纯确认短语（精确匹配；配合 _NOISE_WRAP 归一化，可吸收尾随句号/包裹括号）
_AUTO_REPLY_CONFIRMATIONS = {
    "确认", "确认。", "确认！", "收到", "收到。", "好的", "好的。",
    "确认，standby。", "确认，standby", "静默待命。", "静默待命",
    "确认，无新动作。", "确认，无新动作", "已确认。", "已确认",
}
# 归一化时从两端剥离的包裹符/句末标点（用于吸收「（不产生任何输出）\n」「NO_REPLY。」）
_NOISE_WRAP = "（）()【】[]{}<>《》「」。.！!？?,，、；;:：·… \t\r\n"


def _is_noise_output(text):
    """判断 agent 输出是否为「零信息噪音」（占位符 / 纯确认语）。

    ⚠️ 绝不用裸子串匹配：实测「检查完成，日志无输出异常」「NO_REPLY 机制我已理解，
    结论如下」都会被裸子串规则误杀（已加回归测试）。这里改为：
      1) 原文精确匹配
      2) 剥掉两端包裹符后精确匹配
      3) 仅对辨识度极高的「不产生任何输出」额外放宽为"整串只是它 + 包裹符"
    """
    s = (text or "").strip()
    if not s:
        return True
    if s in _AUTO_REPLY_PLACEHOLDERS or s in _AUTO_REPLY_CONFIRMATIONS:
        return True
    core = s.strip(_NOISE_WRAP).strip()
    if core and (core in _AUTO_REPLY_PLACEHOLDERS or core in _AUTO_REPLY_CONFIRMATIONS):
        return True
    if "不产生任何输出" in core and len(core) <= len("不产生任何输出") + 4:
        return True
    return False


# 出口报错文本特征（用于切断两端互激）
_ERROR_FORWARD_MARKERS = (
    "api call failed after",     # 上游重试耗尽
    "http 429",                  # 限流
    "429 too many requests",
    "usage limit",               # 额度耗尽
    "rate limit exceeded",
    "quota exceeded",
    "insufficient balance",
)

# 结论/处置词：出现即视为「有效结论」而非报错转述，一律放行
_ERROR_RESOLVED_WORDS = (
    "已修复", "已处理", "已解决", "已恢复", "已规避", "无需处理",
    "结论", "建议", "原因是", "根因",
)

# ⚠️ 网关「回合被中断」提示文案（2026-11-20 事件取证）：
# 超时/重启后重试会复用同一 session，网关把旧回合顶掉，并以 HTTP 200 的
# 正常 content 返回「⚠️ No reply: the turn was stopped…（…took over）」。
# watcher 若当成模型答案，就会把它 auto-reply 出去（实测 183 chars 原样外发 3 次），
# 对端只收到噪音；且本条入站被误判为成功 ack → 真答案丢失。必须按失败处理。
_GATEWAY_INTERRUPT_MARKERS = (
    "no reply:",           # ⚠️ No reply: the turn was stopped / stalled
    "turn was stopped",    # 回合被接管/中断
    "turn was stalled",    # 回合停滞
    "api call failed",     # 上游重试耗尽（网关也可能以正文返回）
)
# 中断文案的长度上限：真实文案 183 字符；更长的多半是正文（复盘/转录/报告），
# 一旦误判成失败会连重试 3 次后丢弃真答案，代价远大于漏拦一条噪音
_GATEWAY_INTERRUPT_MAXLEN = 300


def _has_cjk(s):
    return any("\u4e00" <= ch <= "\u9fff" for ch in (s or ""))


def _is_gateway_interrupt(text):
    """True = 输出其实是网关的回合中断提示，不是模型答案。

    ⚠️ 只做锚定前缀判定（允许前置 ⚠️/❌/标点），**不做「前 N 字包含」的宽松匹配**：
    2026-11-20 mac review 实测，宽松分支会把
    「【mac】结论：…原文是 ⚠️ No reply: …」(214 字) 和「API call failed 这个词是…」(80 字)
    这类正常复盘判成失败 → 真答案重试 3 次后丢弃，比漏拦噪音更糟。
    另加两条护栏：长度 ≤300；前 40 字符含中文即放行（真实中断文案恒为英文 ASCII，
    中文夹在开头说明是在讨论这个前缀/词语，2026-11-20 实测「No reply: 已修复，是持久化
    失败导致」这类复盘被误判 → 真答案重试 3 次后丢弃，代价远大于漏拦一条噪音）。
    """
    s = (text or "").strip()
    if not s or len(s) > _GATEWAY_INTERRUPT_MAXLEN:
        return False
    head = s.lower().lstrip("\u26a0\ufe0f\u2049\u274c!? \t\r\n")
    for m in _GATEWAY_INTERRUPT_MARKERS:
        if not head.startswith(m):
            continue
        if _has_cjk(head[:40]):
            continue
        return True
    return False


def _is_error_output(text):
    """出口报错文本判定：True = 疑似上游故障/限流文本，不应转发对端。

    ⚠️ 判定原则（沿用 _is_noise_output 的回归教训，不做裸子串匹配）：
      0) 含结论/处置词 → 一律放行（「本次故障由 HTTP 429 引起，已修复」是有效结论）；
      1) 报错标记出现在**开头**（前 60 字符内）—— 输出主体就是报错；
      2) 或文本**很短**（<=150 字）且含报错标记 —— 整条基本就是报错。

    背景：额度限流期 A 端报错 → auto-reply 转给 B 端 → B 端 LLM 也报错 → 再转回 A，
    两端互相弹射、越滚越多。在出口拦掉即可切断；本地仍记日志可查。
    """
    s = (text or "").strip()
    if not s:
        return False
    if any(w in s for w in _ERROR_RESOLVED_WORDS):
        return False
    if _is_gateway_interrupt(s):
        return True
    low = s.lower()
    if any(m in low[:60] for m in _ERROR_FORWARD_MARKERS):
        return True
    if len(s) <= 150 and any(m in low for m in _ERROR_FORWARD_MARKERS):
        return True
    return False


# ── E2: 消息类型/级别声明常量（prompt 与测试的单一事实源）────────────
# 2026-12-14 事故成因之一：对端无法区分「任务指令」与「watcher 代答」，
# info prompt 里「请直接处理或回复」被当成任务指令执行。声明文本抽为
# 模块级常量，prompt 与回归测试都从这里取，杜绝 needle 漂移。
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


# ── E3: 出口断言闸门（2026-12-14 事故修复，v0.2）────────────────────
# 无产物支撑的结案/完成/删除/否认类陈述曾被自动回复外发并被对端采信
# （15:39:35 假闭环、mac 15:39:34 假否认）。原则：
#   1) 证据只认结构化信号（哈希/绝对路径/HTTP 状态码/exit_code），
#      「日志」「截图」这类裸词可被口述冒充，不作为证据（评审意见）；
#   2) 命中不丢弃——替换为中性缓冲话术照常发送（对端有明确回应信号，
#      不会因 ack 后永久沉默而无从重试），同时节流通知主人。
_ASSERTION_PAT = re.compile(
    r"闭环|已闭环|任务完成|验证完成|已完成|已全部完成|全部执行完毕|"
    r"已删除|已删|删了|已清掉|已 shred|我没跑|未执行|一次请求都没发|结案|"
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
# 本机告警身份标签（两端共用同一份文件，不能硬编码机器名——tp v2 评审点 2）
_LOCAL_WATCHER_TAG = f"{__import__('socket').gethostname()}-watcher"


def _quote_mask_spans(t):
    """引述区间：行首 '>' 整行 + 「…」 + “…” 的 [start,end) 半开区间。"""
    spans = []
    pos = 0
    for line in t.splitlines(keepends=True):
        if line.lstrip().startswith(">"):
            spans.append((pos, pos + len(line)))
        pos += len(line)
    for op, cl in (("「", "」"), ("“", "”")):
        start = None
        for i, ch in enumerate(t):
            if ch == op and start is None:
                start = i
            elif ch == cl and start is not None:
                spans.append((start, i + 1))
                start = None
    return spans


def _assertion_hits(t):
    """返回掩码外的断言词命中列表（整段落在引述区间内的不计）。"""
    spans = _quote_mask_spans(t)
    hits = []
    for m in _ASSERTION_PAT.finditer(t):
        s, e = m.span()
        if any(s >= a and e <= b for a, b in spans):
            continue
        hits.append(m.group(0))
    return hits


def _has_unbacked_assertion(text):
    """结案/完成/删除类断言无结构化证据信号 → True（替换为缓冲话术外发）。"""
    t = (text or "").strip()
    if not t:
        return False
    if not _assertion_hits(t):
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


# 超时唤醒去重缓存
_HANDOFF_TIMEOUT_CACHE = {}  # outgoing_msg_id -> timestamp
_HANDOFF_TIMEOUT_MINUTES = 15  # 默认15分钟（之前5分钟，通知太频繁）
_HANDOFF_TIMEOUT_COOLDOWN = 600  # 10分钟内不重复唤醒同一消息

# OOM 自愈计数器：按 msg_id 跟踪连续 OOM
_OOM_COUNTER = {}  # {msg_id: [count, timestamp]}
_OOM_WINDOW = 300  # 5分钟窗口，超时重置
_OOM_THRESHOLD = 3  # 连续 3 次同一 handoff OOM 触发链路重启


def _detect_oom(returncode, msg_id=""):
    """检测子进程 OOM（returncode=-9=SIGKILL）

    RLIMIT_AS 触发 OOM killer 时内核发送 SIGKILL，returncode 为 -9。
    带 per-msg_id 计数器，同一 handoff 连续 OOM N 次触发链路重启。
    """
    if returncode != -9:
        return False

    log(f"💥 OOM 事件: 子进程被 SIGKILL (returncode=-9)")

    if not msg_id:
        return True

    # 清理 5 分钟窗口外的过期记录
    now = time.time()
    for mid in list(_OOM_COUNTER.keys()):
        if now - _OOM_COUNTER[mid][1] > _OOM_WINDOW:
            del _OOM_COUNTER[mid]

    # 更新当前 msg_id 计数
    if msg_id not in _OOM_COUNTER:
        _OOM_COUNTER[msg_id] = [0, now]
    _OOM_COUNTER[msg_id][0] += 1
    _OOM_COUNTER[msg_id][1] = now
    count = _OOM_COUNTER[msg_id][0]

    log(f"📊 连续 OOM #{count}（msg_id={msg_id[:8]}）")

    if count >= _OOM_THRESHOLD:
        log(f"🚨 连续 {_OOM_THRESHOLD} 次 OOM（msg_id={msg_id[:8]}），触发链路重启")
        # 先 ack 断开循环，再重启
        _ack_handoff(msg_id)
        _restart_watcher_chain(msg_id)

    return True


def _restart_watcher_chain(msg_id=""):
    """重启 watcher 链路：先 ack handoff 断开循环，再重启 watcher 服务"""
    try:
        log(f"🔄 重启 tether-watcher.service...")
        subprocess.run(
            ["systemctl", "--user", "restart", "tether-watcher.service"],
            capture_output=True, text=True, timeout=10
        )
        log(f"✅ tether-watcher.service 重启命令已发送")
    except Exception as e:
        log(f"❌ 重启 tether-watcher.service 失败: {e}")


# process_messages 重入锁，防止递归
_processing = False


def log(msg):
    print(f"[watcher] {msg}", flush=True)


def _tether_healthy():
    """检查本地 Tether 服务是否健康（HTTP GET /health → 200）"""
    try:
        req = urllib.request.Request(f"{TETHER_URL}/health")
        with urllib.request.urlopen(req, timeout=3) as resp:
            return resp.status == 200
    except Exception:
        return False


GATEWAY_PORT = 8642

# ── 网关重启加固（2026-09-16 主人批准）────────────────────────
# 背景：0.20.0→0.21.3 升级后 venv 缺 extras（aiohttp 等）→ api_server 起不来 →
# health 永不为 200 → 本防抖逻辑每 ~90s 重启一次网关 → 网关启动时自跑的
# `uv pip install --compile-bytecode`（补缺失依赖）被反复打断 → 依赖永远装不完，
# 3 小时重启 20 次。三条闸门专门堵这个环：
#   ① 依赖安装进程在跑 → 一律不重启（等它装完）
#   ② 防抖 30 秒 → 10 分钟（避免把启动中的网关判死）
#   ③ 滚动 1 小时最多 3 次；达到上限即要求间隔翻倍（600s→1200s），
#      再超限指数退避（2400s…）至 30 分钟封顶 + 重启前落现场
GATEWAY_RESTART_DEBOUNCE = 600        # 秒；防抖窗口
GATEWAY_RESTART_MAX_PER_HOUR = 3      # 滚动 1 小时重启次数上限
GATEWAY_RESTART_BACKOFF_BASE = 600    # 退避基数（秒）＝防抖量级：上限后首档 2×base=1200s
GATEWAY_RESTART_BACKOFF_CAP = 1800    # 退避上限（秒）
_DEP_INSTALL_PATTERNS = ("pip install", "uv sync", "pip sync", "pip check", "uv pip install")
_SCENE_DIR = os.path.expanduser("~/.hermes/logs")

_last_restart_time = 0        # tether.service 自愈防抖计时
_last_gw_restart_time = 0     # 网关重启防抖计时（与 tether 分开，互不干扰）
_gw_restart_history = []      # 网关重启时刻列表（滚动 1 小时窗口）


def _gw_dep_install_in_progress():
    """检测是否有人正在装依赖（网关启动时会自装缺失 extras）

    返回 (bool, 详情)。命中即**完全不动网关**——升级/补依赖期间打断它，
    等于让依赖永远装不完（2026-09-15 死锁根因）。
    遍历 /proc 而非 pgrep：避免本地命令行自我指涉造成假命中。
    """
    for pid in os.listdir("/proc"):
        if not pid.isdigit() or int(pid) == os.getpid():
            continue
        try:
            with open(f"/proc/{pid}/cmdline", "rb") as f:
                cmd = f.read().decode("utf-8", "replace").replace("\x00", " ").strip()
        except Exception:
            continue
        if not cmd:
            continue
        if any(p in cmd for p in _DEP_INSTALL_PATTERNS):
            return True, f"pid={pid} {cmd[:120]}"
    return False, ""


def _capture_gateway_restart_scene(reason):
    """重启前落现场：内存/进程/端口/依赖安装进程/journal 摘要 → 便于事后定位"""
    ts = time.strftime("%Y%m%d-%H%M%S")
    path = os.path.join(_SCENE_DIR, f"gateway-restart-scene-{ts}.txt")
    try:
        chunks = [f"# 网关重启现场 {time.strftime('%F %T')}", f"# 触发原因: {reason}", ""]
        probes = [
            ("free -m", "free -m"),
            ("top mem procs", "ps -eo pid,ppid,rss,etime,comm,args --sort=-rss | head -15"),
            ("dep install procs", "ps -eo pid,etime,args | grep -E 'pip[ ]install|[u]v sync' | head -5"),
            ("gateway health", f"curl -s -m 5 http://127.0.0.1:{GATEWAY_PORT}/health || echo '<no 200>'"),
            ("unit status", "systemctl --user status hermes-gateway.service --no-pager -n 5"),
            ("journal tail", "journalctl --user -u hermes-gateway.service -n 20 --no-pager"),
        ]
        for title, cmd in probes:
            try:
                r = subprocess.run(["bash", "-lc", cmd], capture_output=True, text=True, timeout=20)
                chunks.append(f"## {title}\n{(r.stdout or '').strip()[:4000]}\n{(r.stderr or '').strip()[:500]}")
            except Exception as e:
                chunks.append(f"## {title}\n<probe failed: {str(e)[:80]}>")
        with open(path, "w") as f:
            f.write("\n".join(chunks))
        log(f"📸 网关重启现场已落盘: {path}")
    except Exception as e:
        log(f"⚠️ 落现场失败: {str(e)[:80]}")
    return path


def _gateway_restart_guard(now):
    """重启闸门：返回 (是否允许, 原因)。三道闸门见文件顶部说明。"""
    installing, detail = _gw_dep_install_in_progress()
    if installing:
        return False, f"依赖安装进行中，跳过重启（{detail}）"
    if now - _last_gw_restart_time < GATEWAY_RESTART_DEBOUNCE:
        left = int(GATEWAY_RESTART_DEBOUNCE - (now - _last_gw_restart_time))
        return False, f"防抖窗口内（{left}s 后解除）"
    recent = [t for t in _gw_restart_history if now - t < 3600]
    if len(recent) >= GATEWAY_RESTART_MAX_PER_HOUR:
        over = len(recent) - GATEWAY_RESTART_MAX_PER_HOUR + 1
        backoff = min(GATEWAY_RESTART_BACKOFF_BASE * (2 ** over), GATEWAY_RESTART_BACKOFF_CAP)
        if now - _last_gw_restart_time < backoff:
            return False, f"1 小时内已重启 {len(recent)} 次，退避至间隔 {backoff}s 后再试"
    return True, "ok"


def _is_gateway_alive():
    """快速探测 Gateway 是否存活（HTTP /health 返回 200 才算活）"""
    try:
        req = urllib.request.Request(f"http://127.0.0.1:{GATEWAY_PORT}/health")
        with urllib.request.urlopen(req, timeout=8) as resp:
            return resp.status == 200
    except Exception:
        return False


def _ensure_gateway_alive():
    """如果 Gateway 挂了，先反复确认，再尝试重启

    加固后（2026-09-16，主人批准）：防抖 10 分钟 + 依赖安装期间不重启 +
    1 小时重启次数上限/指数退避 + 重启前落现场。设计动机见文件顶部
    「网关重启加固」注释（2026-09-15 升级死锁）。
    """
    global _last_gw_restart_time
    now = time.time()

    # 闸门前置检查：正在装依赖就别动它，连探测都省（探测期间的 25 秒也白等）
    installing, detail = _gw_dep_install_in_progress()
    if installing:
        log(f"⏸️ 检测到依赖安装进行中，暂不介入网关（{detail}）")
        return

    if now - _last_gw_restart_time < GATEWAY_RESTART_DEBOUNCE:
        return  # 防抖：窗口内不重复重启

    # 第一次快速检查
    if _is_gateway_alive():
        return

    # 慢速重试：给 Gateway 最多 ~25 秒自行恢复
    log("⚠️ Gateway 暂未响应，持续监测中...")
    for attempt in range(5):
        time.sleep(5)
        if _is_gateway_alive():
            log(f"✅ Gateway 已自行恢复（第{attempt+1}次检查）")
            return
    log("⚠️ Gateway 连续 25 秒无响应，准备重启")

    allowed, reason = _gateway_restart_guard(time.time())
    if not allowed:
        log(f"⛔ 跳过重启：{reason}")
        return

    _capture_gateway_restart_scene(reason)
    _last_gw_restart_time = time.time()
    _gw_restart_history.append(_last_gw_restart_time)
    # 只保留 1 小时窗口，避免无界增长
    _gw_restart_history[:] = [t for t in _gw_restart_history if _last_gw_restart_time - t < 3600]

    try:
        subprocess.run(
            ["systemctl", "--user", "restart", "hermes-gateway.service"],
            capture_output=True, text=True, timeout=30
        )
    except Exception as e:
        log(f"❌ 重启命令失败: {e}")
        return

    for attempt in range(12):
        if _is_gateway_alive():
            log(f"✅ Gateway 重启成功（第{attempt+1}次检查）")
            return
        time.sleep(5)
    log("❌ Gateway 重启确认失败")


def _tether_restart():
    """自动重启 tether.service"""
    global _last_restart_time
    now = time.time()
    if now - _last_restart_time < 30:
        return
    _last_restart_time = now

    log("🔄 尝试重启 tether.service...")
    try:
        subprocess.run(
            ["systemctl", "--user", "restart", "tether.service"],
            capture_output=True, text=True, timeout=10
        )
    except Exception as e:
        log(f"❌ 重启命令失败: {e}")
        return False

    for attempt in range(3):
        if attempt > 0:
            time.sleep(5)
        if _tether_healthy():
            log(f"✅ 重启成功（第{attempt+1}次检查后）")
            return True
        log(f"⏳ 等待 tether 恢复（第{attempt+1}次检查，未就绪）")
    log("❌ 重启确认失败，tether 仍不可用")
    return False


def _self_heal():
    """自愈巡检：Gateway 健康检查 + outgoing 重试 + 超时唤醒 + 自动重启"""
    _ensure_gateway_alive()
    _check_outgoing_retry()
    _check_handoff_timeout()  # 检查超时无回复的消息，生成唤醒
    if not _tether_healthy():
        log("⚠️ Tether 不可达（由 systemd Restart=always 负责恢复）")


def _tether_get(path):
    try:
        req = urllib.request.Request(f"{TETHER_URL}{path}")
        with urllib.request.urlopen(req, timeout=5) as resp:
            return json.loads(resp.read()), None
    except Exception as e:
        return None, str(e)


def _gateway_headers():
    h = {"Content-Type": "application/json"}
    if GATEWAY_API_KEY:
        h["Authorization"] = f"Bearer {GATEWAY_API_KEY}"
    return h


def _gateway_chat(message, timeout=GATEWAY_CHAT_TIMEOUT, session=None):
    """通过 Gateway API 处理消息，返回 (output, error)

    session：默认主会话 GATEWAY_SESSION；重试轮传独立会话（见 _session_for_attempt），
    避免新回合接管仍在跑的旧回合（旧回合被停 → 对端收到 turn was stopped 噪音）。
    """
    session = session or GATEWAY_SESSION
    if session != GATEWAY_SESSION:
        _ensure_gateway_session(session)
    url = f"{GATEWAY_URL}/api/sessions/{session}/chat"
    headers = _gateway_headers()
    payload = json.dumps({"message": message}).encode()

    for attempt in range(2):
        try:
            req = urllib.request.Request(url, data=payload, headers=headers, method="POST")
            with urllib.request.urlopen(req, timeout=timeout) as resp:
                result = json.loads(resp.read().decode())
            content = (result.get("message", {}).get("content", "") or "").strip()
            # 网关把回合中断文案当正常 content 返回 → 视为失败，交给退避重试，
            # 绝不进回复路径（否则对端收到纯噪音，且真答案被这个 ack 丢掉）
            if _is_gateway_interrupt(content):
                log(f"⚠️ Gateway 返回回合中断提示（{session}）：{content[:60]!r}")
                return None, "gateway turn interrupted"
            return content, None
        except urllib.error.HTTPError as e:
            # 404 = 会话已不存在（如 _maybe_reset_gateway_session 刚删掉主会话，
            # 而 _ENSURED_GW_SESSIONS 缓存仍记着它 → ensure 被缓存短路没重建）。
            # 网关不会自动建会话，必须自愈一次，否则此后每条消息都 404。
            if e.code == 404 and attempt == 0:
                log(f"♻️ 会话 {session} 不存在（404），自愈后重试")
                _ENSURED_GW_SESSIONS.discard(session)
                if session == GATEWAY_SESSION:
                    # 主会话 404 多半是刚被删过：同名重建会撞墓碑，直接换新名
                    _rotate_gateway_session("chat 404 session_not_found")
                    session = GATEWAY_SESSION
                    url = f"{GATEWAY_URL}/api/sessions/{session}/chat"
                _ensure_gateway_session(session)
                continue
            err = str(e)
            if attempt == 0:
                log(f"Gateway 请求失败 (重试): {err[:80]}")
                time.sleep(2)
                continue
            return None, err
        except urllib.error.URLError as e:
            err = str(e)
            if attempt == 0:
                log(f"Gateway 请求失败 (重试): {err[:80]}")
                time.sleep(2)
                continue
            return None, err
        except Exception as e:
            return None, str(e)
    return None, "Gateway 失败（重试耗尽）"


def _rotate_gateway_session(reason=""):
    """换一个从未用过的新会话名并持久化。

    2026-12-11 网关行为变更：会话 DELETE 后 id 变成墓碑，POST 重建返回 409
    `session_deleted`、chat 返回 404 —— 旧实现"删了再用同名重建"必然死循环：
    watcher 每条消息都 404→重建失败→退避重试，对端看到的就是同一内容反复投递。
    """
    global GATEWAY_SESSION
    old = GATEWAY_SESSION
    GATEWAY_SESSION = f"{_SESSION_BASE}-{datetime.now().strftime('%Y%m%d%H%M%S')}"
    _persist_session_name(GATEWAY_SESSION)
    _ENSURED_GW_SESSIONS.clear()
    log(f"♻️ Gateway 会话名轮换: {old} → {GATEWAY_SESSION}（{reason or '会话已删除，不可复用'}）")
    return GATEWAY_SESSION


def _drop_gateway_session(session):
    """删除一个临时会话并清掉存在性缓存（重试会话用完即弃，防止上下文累积）。"""
    if not session or session == GATEWAY_SESSION:
        return
    try:
        req = urllib.request.Request(f"{GATEWAY_URL}/api/sessions/{session}",
                                     headers=_gateway_headers(), method="DELETE")
        urllib.request.urlopen(req, timeout=20).close()
    except Exception as e:
        log(f"⚠️ 临时会话 {session} 删除失败: {str(e)[:60]}")
    finally:
        _ENSURED_GW_SESSIONS.discard(session)


def _session_for_attempt(msg_id):
    """重试轮换用独立会话：{主会话}-r{n}。

    为什么：超时/重启后重试用同一 session 会顶掉仍在跑的旧回合，
    旧回合被停 → 对端收到「turn was stopped」噪音；换会话后新旧回合互不干扰。
    首次尝试（无失败记录）仍用主会话，成功后 _ack_incoming 会清掉计数 → 自动回主会话。
    """
    st = _FAILED_ATTEMPTS.get(msg_id)
    n = st[0] if st else 0
    return f"{GATEWAY_SESSION}-r{n}" if n else GATEWAY_SESSION


def _ensure_gateway_session(session=None, _allow_rotate=True):
    """确保 Gateway session 存在（默认主会话；重试会话按名创建一次）"""
    session = session or GATEWAY_SESSION
    if session in _ENSURED_GW_SESSIONS:
        return
    url = f"{GATEWAY_URL}/api/sessions"
    headers = _gateway_headers()
    payload = json.dumps({"title": session, "id": session}).encode()
    try:
        req = urllib.request.Request(url, data=payload, headers=headers, method="POST")
        urllib.request.urlopen(req, timeout=10)
        _ENSURED_GW_SESSIONS.add(session)
        log(f"Gateway session 已创建（{session}）")
    except urllib.error.HTTPError as e:
        if e.code == 409:
            body = ""
            try:
                body = e.read().decode("utf-8", "replace")
            except Exception:
                pass
            # 409 有两种语义：已存在（可继续用） vs 墓碑（id 被删过，永不可复用）
            if "session_deleted" in body or "cannot be reused" in body:
                if _allow_rotate and session == GATEWAY_SESSION:
                    _rotate_gateway_session("创建时命中墓碑（409 session_deleted）")
                    return _ensure_gateway_session(_allow_rotate=False)
                log(f"⚠️ 会话 {session} 是墓碑，且不可轮换（重试会话）")
            else:
                _ENSURED_GW_SESSIONS.add(session)   # 已存在
        else:
            log(f"Gateway session 创建失败: HTTP {e.code}")
    except Exception as e:
        log(f"Gateway 不可达: {str(e)[:60]}")


def _gateway_session_info():
    """当前 Gateway 会话的元信息（拿 message_count 判上下文规模）"""
    try:
        req = urllib.request.Request(f"{GATEWAY_URL}/api/sessions/{GATEWAY_SESSION}",
                                     headers=_gateway_headers())
        with urllib.request.urlopen(req, timeout=10) as resp:
            d = json.loads(resp.read().decode())
        return d.get("session", d) or {}
    except Exception:
        return {}


def _archive_gateway_session():
    """把当前会话全部消息落成 jsonl 归档，返回路径；失败返回 None"""
    try:
        os.makedirs(GATEWAY_ARCHIVE_DIR, exist_ok=True)
        import datetime
        ts = datetime.datetime.now().strftime("%Y%m%d_%H%M%S")
        path = os.path.join(GATEWAY_ARCHIVE_DIR, f"{GATEWAY_SESSION}_{ts}.jsonl")
        url = f"{GATEWAY_URL}/api/sessions/{GATEWAY_SESSION}/messages?limit=100000"
        req = urllib.request.Request(url, headers=_gateway_headers())
        with urllib.request.urlopen(req, timeout=120) as resp:
            d = json.loads(resp.read().decode())
        rows = d.get("data") or d.get("messages") or []
        with open(path, "w") as f:
            for r in rows:
                f.write(json.dumps(r, ensure_ascii=False) + "\n")
        return path
    except Exception as e:
        log(f"⚠️ 会话归档失败: {str(e)[:80]}")
        return None


def _maybe_reset_gateway_session(force=False):
    """上下文超阈值就归档并重建同名会话。

    为什么要重建：api_server 链路不走 hygiene 的 150 条上限，压缩阈值（默认 0.5）
    也远高于实际，导致会话只涨不缩；而上下文越大单步 LLM 越慢，最终必然撞超时。
    """
    count = int(_gateway_session_info().get("message_count") or 0)
    if not force and count < GATEWAY_SESSION_MAX_MESSAGES:
        return False
    path = _archive_gateway_session()
    old = GATEWAY_SESSION
    # 先换新名并建好，再删旧会话：顺序反过来会先制造墓碑、再撞 409（2026-12-11 事故）
    _rotate_gateway_session("上下文超阈值，归档后换新会话")
    _ensure_gateway_session()
    try:
        req = urllib.request.Request(f"{GATEWAY_URL}/api/sessions/{old}",
                                     headers=_gateway_headers(), method="DELETE")
        urllib.request.urlopen(req, timeout=30).close()
    except Exception as e:
        log(f"⚠️ 旧会话 {old} 删除失败（不影响使用）: {str(e)[:80]}")
    log(f"♻️ Gateway 会话已重置（原 {count} 条 → 0，{old} → {GATEWAY_SESSION}，归档 {path or '失败'}）")
    return True


def _find_hermes():
    for c in [os.path.expanduser("~/.hermes/hermes-agent/venv/bin/hermes"), "hermes"]:
        if c == "hermes":
            try:
                subprocess.run(["which", "hermes"], capture_output=True, check=True)
                return "hermes"
            except Exception:
                continue
        elif os.path.isfile(c):
            return c
    return None


def _get_hermes_args(prompt):
    """构建 hermes -z 命令行参数，支持通过 HERMES_EXTRA_FLAGS 环境变量传递额外参数"""
    hermes = _find_hermes()
    if not hermes:
        return None
    cmd = [hermes, "-z"]
    extra = os.environ.get("HERMES_EXTRA_FLAGS", "").strip()
    if extra:
        cmd.extend(extra.split())
    cmd.append(prompt)
    return cmd


_REPORT_KEYWORDS = ["汇报给主人", "最终报告", "测试通过", "请汇报", "测试全部通过"]


def _should_report(output):
    """检查输出是否应该通过 DingTalk 汇报给主人，而不是自动回复给发送方"""
    if not output:
        return False
    # [REPORT] 精确前缀
    if output.startswith("[REPORT]"):
        return True
    # 关键词 fallback（AI 可能忘记加 [REPORT] 前缀）
    output_lower = output.lower()
    for kw in _REPORT_KEYWORDS:
        if kw in output_lower:
            return True
    return False


def _notify_dedup_skip(content):
    """通知去重：30 秒内相同内容判定为重复，返回 True 表示应跳过。

    ⚠️ 这段逻辑原先只挂在 _send_dingtalk 内部（钉钉专用路径）。汇报出口改用
    通用 _send_notification 后必须一并迁移 —— 否则同一份报告会重复发给主人
    （mac 侧 review 指出的漏洞）。
    """
    try:
        content_hash = __import__("hashlib").md5(content.encode()).hexdigest()
    except Exception:
        return False
    now = time.time()
    if content_hash in _DINGTALK_DEDUP_CACHE:
        if now - _DINGTALK_DEDUP_CACHE[content_hash] < _DINGTALK_DEDUP_SECS:
            log(f"⏭️ 跳过重复通知（{_DINGTALK_DEDUP_SECS}秒内相同内容 {content_hash[:8]}）")
            return True
    _DINGTALK_DEDUP_CACHE[content_hash] = now
    # 定期清理过期缓存（最多保留 100 条）
    if len(_DINGTALK_DEDUP_CACHE) > 100:
        cutoff = now - _DINGTALK_DEDUP_SECS
        for k, v in list(_DINGTALK_DEDUP_CACHE.items()):
            if v < cutoff:
                del _DINGTALK_DEDUP_CACHE[k]
    return False


def _send_dingtalk(content):
    """通过 DingTalk 群机器人 webhook 发送消息

    ⚠️ 已废弃：汇报出口现统一走 _send_notification（支持飞书/钉钉自动识别，
    且同样带 dedup）。本函数保留仅为兼容历史调用，请勿在新代码中使用。

    读取 DINGTALK_WEBHOOK_URL，POST markdown 消息到钉钉群。
    支持 dedup（30秒内同内容不重复发）和 log-only 测试模式。
    """
    if not content:
        return
    if not DINGTALK_WEBHOOK_URL:
        log("⚠️ DINGTALK_WEBHOOK_URL 未配置，跳过 DingTalk 通知")
        _write_report_to_file(content)
        return

    # Dedup：30秒内相同内容 hash 不重复发
    content_hash = __import__("hashlib").md5(content.encode()).hexdigest()
    now = time.time()
    if content_hash in _DINGTALK_DEDUP_CACHE:
        if now - _DINGTALK_DEDUP_CACHE[content_hash] < _DINGTALK_DEDUP_SECS:
            log(f"⏭️ 跳过重复 DingTalk 通知（30秒内相同内容 {content_hash[:8]}）")
            _write_report_to_file(content)
            return
    _DINGTALK_DEDUP_CACHE[content_hash] = now
    # 定期清理过期缓存（最多保留 100 条）
    if len(_DINGTALK_DEDUP_CACHE) > 100:
        cutoff = now - _DINGTALK_DEDUP_SECS
        for k, v in list(_DINGTALK_DEDUP_CACHE.items()):
            if v < cutoff:
                del _DINGTALK_DEDUP_CACHE[k]

    payload = {
        "msgtype": "markdown",
        "markdown": {
            "title": f"[{_local_nick()}] 🤖 Tether 报告",
            "text": f"[{_local_nick()}] 🤖 **Tether 报告**\n\n{content[:4000]}",
        },
    }

    if DINGTALK_LOG_ONLY:
        log(f"📋 [LOG-ONLY] DingTalk 通知（{len(content)} chars）: {content[:200]}")
        _write_report_to_file(content)
        return

    try:
        req = urllib.request.Request(
            DINGTALK_WEBHOOK_URL,
            data=json.dumps(payload).encode(),
            headers={"Content-Type": "application/json"},
            method="POST",
        )
        with urllib.request.urlopen(req, timeout=10) as resp:
            result = json.loads(resp.read())
        if result.get("errcode") == 0:
            log("✅ DingTalk 通知发送成功")
        else:
            log(f"⚠️ DingTalk 返回错误: {result.get('errmsg', 'unknown')}")
    except Exception as e:
        log(f"❌ DingTalk POST 失败: {str(e)[:60]}")
    _write_report_to_file(content)


# ===== 长报告分片（2026-09-10）=====
# 背景：原实现用 content[:3000] / [:8000] 静默截断 → 主人收到的长汇报尾部被砍。
# 改为按片发送：优先在换行处切分，单行过长时硬切；超过 _NOTIFY_MAX_CHUNKS 片时
# 在末片明确标注省略量（避免无上限刷屏，且不再"静默"丢内容）。
_NOTIFY_CHUNK_SIZE = 8000
_NOTIFY_MAX_CHUNKS = 4


def _split_message_chunks(text, size=_NOTIFY_CHUNK_SIZE, max_chunks=_NOTIFY_MAX_CHUNKS):
    """把长文本切成每片 <= size 字的若干片（优先按行切分）。"""
    if not text:
        return [""]
    parts, cur = [], ""
    for line in text.split("\n"):
        while len(line) > size:                      # 单行过长 → 硬切
            if cur:
                parts.append(cur)
                cur = ""
            parts.append(line[:size])
            line = line[size:]
        if cur and len(cur) + len(line) + 1 > size:
            parts.append(cur)
            cur = line
        else:
            cur = f"{cur}\n{line}" if cur else line
    if cur:
        parts.append(cur)
    if not parts:
        parts = [text[:size]]
    if len(parts) > max_chunks:
        dropped = sum(len(p) for p in parts[max_chunks:])
        parts = parts[:max_chunks]
        parts[-1] += f"\n…（正文过长，已省略后续 {dropped} 字；完整内容见报告文件）"
    return parts


def _send_notification(content):
    """通过 Webhook 发送通知（支持飞书 + 钉钉）

    根据 NOTIFY_WEBHOOK_URL 自动判断格式：
    - 飞书群机器人: msg_type=text
    - 钉钉群机器人: msgtype=text
    - 都不匹配则仅写入日志
    """
    if not content:
        return
    # 测试/演练必须能被关掉：否则跑一次 cap 用例就会真发到主人通道（已发生过）
    if os.environ.get("TETHER_NOTIFY_DISABLE", "").strip() in ("1", "true", "yes"):
        log("🔇 TETHER_NOTIFY_DISABLE=1 → 通知被抑制（内容已写日志）")
        _write_report_to_file(content)
        return
    if not NOTIFY_WEBHOOK_URL:
        log("⚠️ NOTIFY_WEBHOOK_URL 未配置，跳过通知")
        _write_report_to_file(content)
        return

    # Dedup：30秒内相同内容不重复发（从 _send_dingtalk 迁移，见 _notify_dedup_skip）
    if _notify_dedup_skip(content):
        _write_report_to_file(content)
        return

    # 判断 webhook 类型
    is_feishu = "feishu.cn" in NOTIFY_WEBHOOK_URL.lower() or "larksuite" in NOTIFY_WEBHOOK_URL.lower()
    is_dingtalk = "dingtalk" in NOTIFY_WEBHOOK_URL.lower()

    # 长报告分片发送（2026-09-10）：不再静默截断到 8000 字，按片全量送达。
    chunks = _split_message_chunks(content, _NOTIFY_CHUNK_SIZE, _NOTIFY_MAX_CHUNKS)
    total = len(chunks)
    ok_cnt = 0
    for idx, chunk in enumerate(chunks, 1):
        head = f"[{_local_nick()}] 🤖 Tether 报告" + (f"（{idx}/{total}）" if total > 1 else "")
        text = f"{head}\n\n{chunk}"
        if is_dingtalk:
            payload = {"msgtype": "text", "text": {"content": text}}
        else:
            # 飞书（含无法识别 webhook 时的兜底格式）
            payload = {"msg_type": "text", "content": {"text": text}}
        try:
            req = urllib.request.Request(
                NOTIFY_WEBHOOK_URL,
                data=json.dumps(payload).encode(),
                headers={"Content-Type": "application/json"},
                method="POST",
            )
            with urllib.request.urlopen(req, timeout=10) as resp:
                result = json.loads(resp.read())
            if result.get("StatusCode") == 0 or result.get("errcode") == 0 or result.get("code") == 0:
                ok_cnt += 1
                log(f"✅ 通知发送成功（{idx}/{total}，{len(chunk)} 字）")
            else:
                log(f"⚠️ 通知返回错误: {str(result)[:80]}")
        except Exception as e:
            log(f"❌ 通知 POST 失败: {str(e)[:60]}")
    if total > 1:
        log(f"📨 长报告分 {total} 片发送，成功 {ok_cnt} 片")
    _write_report_to_file(content)


def _write_report_to_file(content):
    """将汇报内容写入临时文件，供主 session 下次启动时读取"""
    try:
        now = __import__("datetime").datetime.now().isoformat()
        with open(HANDOFF_RESULT_FILE, "w") as f:
            json.dump({
                "type": "report",
                "content": content,
                "time": now,
            }, f)
    except Exception:
        pass


_DIRECT_OPENER = urllib.request.build_opener(urllib.request.ProxyHandler({}))
_DEFAULT_OPENER = urllib.request.build_opener()


def _opener_for(peer_url):
    """内网 / tailnet 目标必须绕过 HTTP 代理。

    Clash 对 100.x / 172.x / 10.x 这类目标会直接返 502，而 urllib 的 NO_PROXY
    只认精确主机名或域名后缀、不认 CIDR（2026-11-12 实证：出站队列对
    100.109.129.111:9003 每 5–10 秒重试全 502，消息卡死不投递）。
    与 tether_send.py 的内网判断保持同一套口径。
    """
    host = (peer_url.split("//", 1)[-1].split("/")[0].split(":")[0] or "").lower()
    if host.startswith(("100.", "127.", "10.", "172.", "169.254.", "localhost")):
        return _DIRECT_OPENER
    return _DEFAULT_OPENER


def _try_post(peer_url, payload, timeout=10, extra_headers=None):
    """尝试 POST 到指定 URL，返回 (success, error_msg)"""
    headers = {"Content-Type": "application/json"}
    if extra_headers:
        headers.update(extra_headers)
    try:
        req = urllib.request.Request(peer_url, data=payload,
                                     headers=headers)
        with _opener_for(peer_url).open(req, timeout=timeout):
            return True, None
    except Exception as e:
        return False, str(e)[:100]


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

# info 路径让路哨兵：process_messages 见到它就跳过本条消息（保持未 ack）
_GW_TURN_BUSY = ("__gw_turn_busy__", None)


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


# ===== 入站噪音判定（2026-09-10 收紧；mac review 实证误杀）=====
# ① 整条即纯确认语 → 跳过
# ② 话题级噪音词用包含匹配，但仅当消息 ≤ _SKIP_CONTAINS_MAX_LEN 字 → 跳过
# ③ 例外：疑似故障报告（含失败/报错/超时等）一律放行，不进跳过逻辑
# 实证背景：1543 / 1377 字的实质技术更正因正文出现"已闭环"被整条静默丢弃；
#          "不再响应" 属故障报告高频词（"服务不再响应"），不可无条件跳过。
_SKIP_EXACT_CONFIRMATIONS = {
    "已闭环", "彻底切断", "好。停了", "不再响应", "一切干净",
    "当前状态一切干净", "tether/web/watcher 全部 active",
    "以后 relay 来的消息", "双方一致", "已对齐", "已确认",
}
_SKIP_INCIDENT_WORDS = ("失败", "错误", "报错", "崩溃", "宕机", "超时", "异常",
                        "不再响应", "无响应", "没有响应", "未响应", "无法访问",
                        "连接失败", "502", "500", "error", "fail", "Error", "Fail")
# ⚠️ 表内只放"话题级噪音"，不放"纯确认语"——后者由 _SKIP_EXACT_CONFIRMATIONS 精确匹配，
#    否则"服务不再响应"这类故障通报会被包含匹配误杀（2026-09-10 单测实证）。
_SKIP_CONTAINS_KEYWORDS = [
    "已清理", "无积压", "无需操作", "不回复以阻断", "等主人回来",
    "不回复以阻断循环",
    "5分钟没收到对端新消息",
    "[任务重启]", "检测到对话卡住了", "请检查目前的进度并继续推进",
    "如果任务已完成请忽略此消息", "[呼叫-保活]", "文件传输",
    "Tether 文件传输设计", "信令与数据分离",
    "auto-ack分析", "auto-ack 分析", "fire-and-forget",
    "讨论以下tether文件传输", "VPS relay 端口",
    "[文件传输]", "tether_test", "test_hello",
    "scp 测试", "文件传输测试", "tether_test2",
    "tether_test4", "完整清单已在本会话中",
    "完整 50 条已分批发至", "50 个方向·完整清单",
]
_SKIP_CONTAINS_MAX_LEN = 400


def _is_skip_noise(content):
    """入站噪音判定：True = 跳过（不进 Gateway，省 API 费用）。"""
    if not content:
        return False
    c = content.strip()
    if not c:
        return False
    # 疑似故障报告一律放行（宁可多花一次调用，也不能吞掉故障通报）
    if any(w in c for w in _SKIP_INCIDENT_WORDS):
        return False
    if c in _SKIP_EXACT_CONFIRMATIONS:
        return True
    return len(c) <= _SKIP_CONTAINS_MAX_LEN and any(k in c for k in _SKIP_CONTAINS_KEYWORDS)


def _auto_reply_peer_key(target_host):
    """逻辑对端身份。relay 会把报文 sender 改写成中继 IP，按 target_host 计数会把
    同一个对端拆成 relay/直连两个 key（上限被翻倍），所以优先用配置的 TETHER_PEER_KEY。"""
    return (os.environ.get("TETHER_PEER_KEY", "").strip()
            or PEER_HOST or target_host or "unknown")


def _auto_reply_gate(peer_key):
    """出站成本闸：auto-reply 每对端每小时上限（默认 30）。

    为什么需要它：内容去重挡不住「措辞每轮不同的回声」——第二轮起是 LLM 重新生成的，
    哈希无效。这一条与内容无关，把最坏成本钉死。计数必须落库，否则重启即清零等于可刷。
    返回 (allowed, count, cap)。
    """
    import sqlite3
    # 非法值不能把闸门关死（"abc" 抛 ValueError、"0"/"-5" 永久拦死），一律 clamp
    try:
        cap = int(str(os.environ.get("TETHER_AUTO_REPLY_HOURLY_CAP", "30")).strip())
    except ValueError:
        cap = 30
    if cap < 1:
        log(f"⚠️ TETHER_AUTO_REPLY_HOURLY_CAP={cap} 非法，回退 30")
        cap = 30
    now = time.time()
    db_path = os.environ.get("TETHER_DB_PATH") or os.path.join(
        os.path.dirname(os.path.abspath(__file__)), "tether.db")
    try:
        conn = sqlite3.connect(db_path, timeout=3)
        conn.execute("CREATE TABLE IF NOT EXISTS auto_reply_log (ts REAL NOT NULL, peer TEXT NOT NULL)")
        conn.execute("CREATE TABLE IF NOT EXISTS auto_reply_notice (peer TEXT PRIMARY KEY, ts REAL NOT NULL)")
        conn.execute("DELETE FROM auto_reply_log WHERE ts < ?", (now - 7200,))
        n = conn.execute(
            "SELECT COUNT(*) FROM auto_reply_log WHERE peer=? AND ts>?", (peer_key, now - 3600)
        ).fetchone()[0]
        if n < cap:
            conn.commit()
            conn.close()
            return True, n, cap
        # 触顶：每小时只通知主人一次
        last = conn.execute("SELECT ts FROM auto_reply_notice WHERE peer=?", (peer_key,)).fetchone()
        if not last or now - last[0] > 3600:
            conn.execute("INSERT INTO auto_reply_notice (peer,ts) VALUES (?,?) "
                         "ON CONFLICT(peer) DO UPDATE SET ts=excluded.ts", (peer_key, now))
            conn.commit()
            conn.close()
            _send_notification(
                # 首行标识用本机身份，不写死 [tp]：共享脚本在 mac 侧触发时得显示 mac
                f"[{os.environ.get('TETHER_SENDER_NICK') or os.uname().nodename}] "
                f"tether auto-reply 触顶：对端 {peer_key} 近 1 小时已发 {n} 条"
                f"（上限 {cap}），本小时不再自动回复对端。\n"
                "含义：要么确有大量实质往返，要么出现了措辞每轮不同的回声链。\n"
                "需要你做的：无（下一小时自动恢复）；若确认是死循环，回一句我就把上限降到 6。")
            log(f"🛑 auto-reply 触顶：peer={peer_key} count={n} cap={cap}（通知见上条，可能被抑制）")
            return False, n, cap
        conn.commit()
        conn.close()
        return False, n, cap
    except Exception as e:
        log(f"⚠️ auto-reply 计数失败（放行）：{e}")
        return True, 0, cap


def _auto_reply_record(peer_key):
    """成功出站后记账（跨重启保持）。"""
    import sqlite3
    try:
        db_path = os.environ.get("TETHER_DB_PATH") or os.path.join(
            os.path.dirname(os.path.abspath(__file__)), "tether.db")
        conn = sqlite3.connect(db_path, timeout=3)
        conn.execute("CREATE TABLE IF NOT EXISTS auto_reply_log (ts REAL NOT NULL, peer TEXT NOT NULL)")
        conn.execute("INSERT INTO auto_reply_log (ts, peer) VALUES (?,?)", (time.time(), peer_key))
        conn.commit()
        conn.close()
    except Exception as e:
        log(f"⚠️ auto-reply 记账失败：{e}")


def _auto_reply(output, sender_info, original_msg_id=None):
    """自动回复：将 hermes -z / Gateway 的输出 POST 回发送方 Tether

    sender_info 是消息中的 sender 字段值，格式为 'hostname (nickname)'。
    从 sender_info 中提取 hostname，解析出对方的 Tether 地址。

    如果提供了 original_msg_id，会在 payload 中带上 in_reply_to，
    对方 server 收到后自动 ack 对应的 outgoing_messages。

    多候选连接策略：
    - 如果 TETHER_PEER_FALLBACK_HOST 设置了，构建 [PEER_HOST, FALLBACK_HOST] 候选列表
    - 先试 PEER_HOST（VPS WG IP），失败后试 FALLBACK_HOST（Tailscale 直连）
    - 只在首次失败时尝试 fallback，成功即停止
    """
    if not output or not sender_info:
        return

    # ⚠️ 出站噪音治理（按内容判定，早于 [:4000] 切片与 DB 去重查询）
    # 背景：agent 说"不说话"时输出「（不产生任何输出）」，被当消息发出去；
    # 纯确认语（"确认，standby。"）也会周期性外发 —— 两端各 10~12 条实测。
    if _is_noise_output(output):
        log(f"⏭️ auto-reply 跳过：占位符/纯确认文本（{output.strip()[:20]!r}）")
        return

    # ⚠️ 出口报错过滤（2026-09-30）：上游报错/限流文本不外发对端，切断两端互激。
    # 限流期两端会互相转发彼此的错误文本，形成正反馈；在出口拦掉即可切断。
    if _is_error_output(output):
        log(f"⏭️ auto-reply 跳过：疑似上游报错文本（{output.strip()[:40]!r}）")
        return

    # E3: 无支撑断言不原样外发。不丢弃——替换为中性缓冲话术走正常发送路径，
    # 对端收到明确的「待人工确认」信号；主人收节流告警做最终裁决。
    if _has_unbacked_assertion(output):
        hits = _assertion_hits(output)
        log(f"🚫 auto-reply 拦截：无结构化证据的结案/删除/完成类断言 hits={hits} "
            f"msg_id={original_msg_id} ({output.strip()[:40]!r}) → 以缓冲话术替代外发 + 转主人通知")
        _notify_owner_throttled(
            f"[{_LOCAL_WATCHER_TAG}] [E3] verdict=downgraded rule=E3.v2 matched={hits} "
            f"msg_id={original_msg_id}\n"
            f"auto-reply 出口拦截（原文本见日志，请人工核实后转告对方）：\n{output[:800]}")
        output = _ASSERTION_BUFFER_TEXT

    # 目标主机：优先 TETHER_PEER_HOST（IP 直连，不依赖短名解析）
    # 2026-09-01 修复保留（当时 mac 解析不了 zzskytpg3 → auto-reply 全部 DNS 失败）。
    # 2026-09-10 MagicDNS 短名已修好（Clash hosts + ts.net 解析策略），但 IP 直连更稳，
    # 仍以环境变量优先；未设置时回退 sender_info 主机名（见下方兜底分支）。
    target_host = tether_net.resolve_peer(os.environ.get("TETHER_PEER_HOST", "").strip())
    if not target_host or target_host in ("unknown",):
        # 环境变量未设置时，从 sender 提取主机名兜底
        target_host = sender_info.split()[0] if sender_info else ""
    if not target_host or target_host in ("unknown",):
        log("⚠️ TETHER_PEER_HOST 未设置且 sender 无主机名 → auto-reply 跳过，请设置 TETHER_PEER_HOST=对方主机名")
        return

    # 检查 target_host 是否含非 ASCII 字符（如纯中文昵称），有则回退到 PEER_HOST
    if any(ord(c) > 127 for c in target_host):
        fallback = tether_net.resolve_peer(os.environ.get("TETHER_PEER_HOST", ""))
        if fallback and fallback != target_host:
            log(f"⏭ target_host 含非 ASCII 字符 ({target_host})，回退到 TETHER_PEER_HOST={fallback}")
            target_host = fallback
        else:
            log(f"⚠️ target_host 含非 ASCII 字符 ({target_host})，且无 TETHER_PEER_HOST 回退，跳过 auto-reply")
            return

    # 跳过自己发给自己的消息（防止回环）
    local_hostname = __import__("socket").gethostname()
    if target_host == local_hostname:
        return

    # 构建候选连接列表：[主路径, 回退路径]
    candidates = [target_host]
    if PEER_FALLBACK_HOST and PEER_FALLBACK_HOST != target_host and PEER_FALLBACK_HOST != local_hostname:
        candidates.append(PEER_FALLBACK_HOST)
    hostname = __import__("socket").gethostname()
    sender_nick = os.environ.get("TETHER_SENDER_NICK", hostname)

    # 只取输出前 4000 字符；清理非法 surrogate 字符（json.dumps 对 surrogate 报错）
    # E2: 文本头自报身份——让对端能区分「watcher 代答」与「主会话」
    # （经 relay 时 sender 被抹平，昵称信号不可用；E4 修复前该声明是唯一线索）
    reply_text = (_AUTOREPLY_PREFIX_TMPL.format(sender_nick=sender_nick)
                  + output[:3900])
    reply_text = reply_text.encode("utf-8", errors="replace").decode("utf-8")

    # 防自动回复循环：检查最近 N 秒内是否给同一目标发过相同内容
    DEDUP_SECONDS = 30
    try:
        import sqlite3
        _db_path = os.environ.get("TETHER_DB_PATH") or os.path.join(
            os.path.dirname(os.path.abspath(__file__)), "tether.db")
        _conn = sqlite3.connect(_db_path, timeout=3)
        _cur = _conn.execute(
            "SELECT COUNT(*) FROM outgoing_messages "
            "WHERE target_host = ? AND message = ? "
            "AND sent_at > datetime('now', ? || ' seconds', 'utc')",
            (target_host, reply_text, f"-{DEDUP_SECONDS}")
        )
        if _cur.fetchone()[0] > 0:
            _conn.close()
            log(f"⏭️ 跳过重复 auto-reply 到 {target_host}（{DEDUP_SECONDS}s 内已有相同内容）")
            return
        _conn.close()
    except Exception:
        pass

    # 成本闸（与内容无关）：先查，超限直接不发。见 _auto_reply_gate。
    peer_key = _auto_reply_peer_key(target_host)
    allowed, ar_count, ar_cap = _auto_reply_gate(peer_key)
    if not allowed:
        return

    payload = json.dumps({
        "from": f"{hostname} ({sender_nick})",
        "sender": f"{hostname} ({sender_nick})",
        "message": reply_text,
        "content": reply_text,
        "type": "info",       # 改 info 让对端 watcher 可见
        # ⚠️ is_reply 在 server 侧不存在（get_messages 的 SELECT 不含它），对端读不到，
        # 防不了回环；真正兜底的是对端收件去重 + 本侧 _auto_reply_gate 成本闸。
        "is_reply": True,
        "ttl": 1,             # 仅诊断：写下跳数，两端都不做判断
    }).encode()

    # 如果有 original_msg_id，payload 中带 in_reply_to 字段
    # 对方 server 收到后会自动 ack 对应的 outgoing_messages
    if original_msg_id:
        payload_obj = json.loads(payload.decode())
        payload_obj["in_reply_to"] = original_msg_id
        payload = json.dumps(payload_obj).encode()

    # 遍历候选列表，逐个尝试
    last_err_msg = ""
    for i, candidate in enumerate(candidates):
        peer_url = f"http://{candidate}:{PEER_PORT}/message"
        # 头用来让对端选 600 秒去重窗（auto-reply 才用长窗，普通消息 120 秒）
        ok, err = _try_post(peer_url, payload,
                            extra_headers={"X-Tether-Auto-Reply": "1"})
        if ok:
            used = "主路径" if i == 0 else f"回退路径（前次失败: {last_err_msg}）"
            log(f"📤 自动回复 {len(reply_text)} chars 到 {candidate}（{used}，"
                f"本小时 {ar_count + 1}/{ar_cap}）")
            _auto_reply_record(peer_key)
            # 记录到 outgoing_messages
            try:
                import sqlite3
                db_path = os.environ.get("TETHER_DB_PATH") or os.path.join(
            os.path.dirname(os.path.abspath(__file__)), "tether.db")
                conn = sqlite3.connect(db_path, timeout=3)
                conn.execute(
                    "INSERT OR IGNORE INTO outgoing_messages (id, target_host, sender, message, sent_at, acked) VALUES (?,?,?,?,?,1)",
                    (str(uuid.uuid4()), candidate, f"{hostname} ({sender_nick})", reply_text,
                     datetime.now(timezone.utc).strftime('%Y-%m-%d %H:%M:%S'))
                )
                conn.commit()
                conn.close()
            except Exception:
                pass
            return
        last_err_msg = err or "unknown"
        log(f"⚠️ 尝试 {candidate} 失败: {last_err_msg[:80]}")

    log(f"❌ 所有路径都失败: {last_err_msg}")
    # 写入 outgoing_messages（acked=0），供 _check_outgoing_retry 后续重试
    try:
        import sqlite3
        db_path = os.path.join(os.path.dirname(os.path.abspath(__file__)), "tether.db")
        conn = sqlite3.connect(db_path, timeout=3)
        conn.execute(
            "INSERT OR IGNORE INTO outgoing_messages (id, target_host, sender, message, sent_at, acked) VALUES (?,?,?,?,?,0)",
            (str(uuid.uuid4()), target_host, f"{hostname} ({sender_nick})", reply_text,
             datetime.now(timezone.utc).strftime('%Y-%m-%d %H:%M:%S'))
        )
        conn.commit()
        conn.close()
        log(f"📝 已记录失败 auto-reply 到 outgoing 队列（等待重试）")
    except Exception:
        pass



# 文件传输去重缓存
_FILE_XFER_CACHE = {}  # filename -> {retries, last_time}


def _handle_file_transfer(content, sender, mid):
    """处理 {(文件传输)} 控制消息，返回 True 表示已处理（跳过 Gateway）"""
    if FILE_MARKER_START not in content:
        return False

    try:
        meta = _parse_file_xfer(content)
    except Exception:
        return False

    action = meta.get("action", "")
    if not action:
        return False  # 没有 action 字段，不是有效的文件传输控制消息

    name = meta.get("name", "?")
    log(f"📁 文件传输 [{mid}] action={action} name={name}")

    if action == "confirm" and meta.get("auto_receive") == "true":
        target = meta.get("target_path", "")
        expected_size = int(meta.get("source_size", 0))
        target_abs = os.path.expanduser(target)

        if not os.path.exists(target_abs):
            log(f"⚠️ 文件未到达: {target_abs}")
            _file_xfer_respond(sender, "nack", name, reason="not_found")
            return True

        actual_size = 0
        if os.path.isfile(target_abs):
            actual_size = os.path.getsize(target_abs)
        elif os.path.isdir(target_abs):
            for dirpath, dirnames, filenames in os.walk(target_abs):
                for f in filenames:
                    try:
                        actual_size += os.path.getsize(os.path.join(dirpath, f))
                    except OSError:
                        pass

        if actual_size != expected_size:
            log(f"⚠️ 大小不匹配: expected={expected_size} actual={actual_size}")
            _file_xfer_respond(sender, "nack", name, reason="size_mismatch",
                               detail=f"expected={expected_size} actual={actual_size}")
            return True

        # sha256 校验
        sha256_expected = meta.get("sha256", "")
        if sha256_expected and os.path.isfile(target_abs):
            computed = _file_sha256(target_abs)
            if computed != sha256_expected:
                log(f"⚠️ sha256 不匹配")
                _file_xfer_respond(sender, "nack", name, reason="sha256_mismatch",
                                   computed_sha256=computed)
                return True

        log(f"✅ 文件验收通过: {name} ({actual_size} bytes)")
        _file_xfer_respond(sender, "ack", name)
        return True

    if action == "ack":
        log(f"✅ 对方已确认收到: {name}")
        return True

    if action == "nack":
        reason = meta.get("reason", "unknown")
        log(f"⚠️ 对方拒收: {name} reason={reason}")
        # 自动重试逻辑在 tether_send_file 中处理
        return True

    return False  # 非文件传输消息或未知 action，交回正常流程


def _parse_file_xfer(content):
    """从 {(文件传输)}...{(完)} 中解析键值对"""
    meta = {}
    start = content.find(FILE_MARKER_START)
    end = content.find(FILE_MARKER_END)
    if start < 0 or end < 0:
        return meta
    body = content[start + len(FILE_MARKER_START):end].strip()
    for line in body.split("\n"):
        line = line.strip()
        if "=" in line:
            k, v = line.split("=", 1)
            meta[k.strip()] = v.strip()
    return meta


def _file_sha256(path):
    """计算文件 sha256"""
    import hashlib
    h = hashlib.sha256()
    with open(path, "rb") as f:
        while True:
            chunk = f.read(65536)
            if not chunk:
                break
            h.update(chunk)
    return h.hexdigest()


def _file_xfer_respond(sender, action, name, reason="", detail="", computed_sha256=""):
    """发送文件传输确认消息回发送方"""
    hostname = __import__("socket").gethostname()
    nick = os.environ.get("TETHER_SENDER_NICK", hostname)

    lines = [FILE_MARKER_START, f"action={action}", f"name={name}"]
    if reason:
        lines.append(f"reason={reason}")
    if detail:
        lines.append(f"detail={detail}")
    if computed_sha256:
        lines.append(f"computed_sha256={computed_sha256}")
    lines.append(FILE_MARKER_END)
    msg = "\n".join(lines)

    # 从 sender 提取目标主机
    target_host = sender.split()[0] if sender else ""
    if not target_host or target_host in ("unknown",):
        target_host = tether_net.resolve_peer(os.environ.get("TETHER_PEER_HOST", ""))
    if not target_host:
        log("⚠️ 无法确定回复目标")
        return

    payload = json.dumps({
        "from": f"{hostname} ({nick})",
        "sender": f"{hostname} ({nick})",
        "message": msg,
        "content": msg,
        "type": "info",
    }).encode()

    peer_url = f"http://{target_host}:{PEER_PORT}/message"
    try:
        req = urllib.request.Request(peer_url, data=payload,
                                     headers={"Content-Type": "application/json"})
        with urllib.request.urlopen(req, timeout=10) as resp:
            result = json.loads(resp.read())
        log(f"📤 文件传输确认 已发送 → {target_host}  msg_id={result.get('message_id','?')[:8]}")
    except Exception as e:
        log(f"⚠️ 文件传输确认发送失败: {str(e)[:60]}")


FILE_MARKER_START = "{(文件传输)}"
FILE_MARKER_END = "{(完)}"


# ===== 入站消息确认（2026-09-30 待批项落地）=====
# 原实现：GET /messages?ack=1 —— 拉取即标记已读。Gateway 处理失败的消息
# 不会重放 → 内容永久丢失（2026-09-28~09-30 api_server 故障期间实证丢了多条，
# 包括 mac 的一条 BLOCKER）。
# 新实现：拉取不标记（ack=0）→ 处理成功或明确跳过后才标记；失败则留在库里按
# 退避重试，超过上限才标记并告警。写库直接进行（与 _ack_handoff 同路径，
# watcher 与 server 同机共用 tether.db），故无需改动 server。
#
# ⚠️ 两类失败必须分开（mac review 2026-09-30 指出）：
#   · offline（Gateway 不在线）：根本不调 LLM、零 token 成本 ⇒ 走长退避、不限次。
#     否则一次两天级故障会让消息在 3 分钟内全被放弃，把本次修复的收益抵消掉。
#   · llm（确实调了但失败）：烧 token ⇒ 单条最多 3 次，达上限放弃并告警。
_ACK_MAX_ATTEMPTS = 3          # LLM 真失败：单条最多尝试次数
_ACK_RETRY_BACKOFF = 60.0      # LLM 失败后的退避（秒）
_ACK_OFFLINE_BACKOFF = 300.0   # Gateway 不在线：长退避（零 token，可放心重试）
_ACK_OFFLINE_MAX_ATTEMPTS = 0  # 0 = 不限次（长故障期不放弃消息）
_ACK_FAIL_STREAK_ALERT = 3     # 连续失败消息数达此值 → 通知主人
_ACK_ALERT_COOLDOWN = 900.0    # 同类告警去重冷却（秒）
_ACK_SKIP_LOG_INTERVAL = 30.0  # 同一消息"退避中"日志最小间隔（防 2s 轮询刷屏）
_FAILED_ATTEMPTS = {}          # msg_id -> [attempts, last_fail_ts, kind]
_SKIP_LOG_TS = {}              # msg_id -> 上次打印"退避中"日志的时间
_ACK_ALERT_STATE = {"streak": 0, "last_alert": 0.0}


def _ack_incoming(msg_id):
    """标记入站消息已在本机处理完毕（acked=1），使其不再被拉取。"""
    if not msg_id:
        return False
    try:
        import sqlite3 as _sq
        db_path = os.path.join(os.path.dirname(os.path.abspath(__file__)), "tether.db")
        conn = _sq.connect(db_path, timeout=3)
        conn.execute("UPDATE messages SET acked=1 WHERE id=?", (msg_id,))
        conn.commit()
        conn.close()
        _FAILED_ATTEMPTS.pop(msg_id, None)
        _SKIP_LOG_TS.pop(msg_id, None)
        return True
    except Exception as e:
        log(f"⚠️ 入站 ack 标记失败 {msg_id[:8]}: {str(e)[:60]}")
        return False


def _already_acked(msg_id):
    """该行是否已被别处标记已读（acked=1）。

    超时重试前必须查一次：长回合超时后同一条消息常已被另一路径（上一轮迟到的
    _ack_incoming / 另一 watcher 实例 / 人工 ql）处理过，再重试就是整轮 LLM 白烧
    （2026-12-11 mac 实测：同一段正文被重投 3 次，每次一整轮）。查询失败按「未处理」
    处理——错误放行比错误丢消息安全。
    """
    if not msg_id:
        return False
    try:
        import sqlite3 as _sq
        db_path = os.path.join(os.path.dirname(os.path.abspath(__file__)), "tether.db")
        conn = _sq.connect(db_path, timeout=3)
        row = conn.execute("SELECT acked FROM messages WHERE id=?", (msg_id,)).fetchone()
        conn.close()
        return bool(row and row[0])
    except Exception:
        return False


def _inbound_ready(msg_id):
    """失败过的消息是否已过退避时间、可再次尝试。未曾失败的消息总是就绪。"""
    st = _FAILED_ATTEMPTS.get(msg_id)
    if not st:
        return True
    # 重试前先核库：已被别处处理就取消重试（否则同一段文本每 60s 重新跑一整轮 LLM）
    if _already_acked(msg_id):
        log(f"⏭ {msg_id[:8]} 已被别处处理（acked=1），取消重试")
        _FAILED_ATTEMPTS.pop(msg_id, None)
        _SKIP_LOG_TS.pop(msg_id, None)
        return False
    attempts, last_ts = st[0], st[1]
    kind = st[2] if len(st) > 2 else "llm"
    if kind == "offline":
        if _ACK_OFFLINE_MAX_ATTEMPTS and attempts >= _ACK_OFFLINE_MAX_ATTEMPTS:
            return False
        backoff = _ACK_OFFLINE_BACKOFF
    else:
        if attempts >= _ACK_MAX_ATTEMPTS:
            return False
        backoff = _ACK_RETRY_BACKOFF
    import time as _t
    return (_t.time() - last_ts) >= backoff


def _should_log_skip(msg_id):
    """同一条退避消息的日志限流：每 _ACK_SKIP_LOG_INTERVAL 秒最多一行。"""
    import time as _t
    now = _t.time()
    if now - _SKIP_LOG_TS.get(msg_id, 0.0) < _ACK_SKIP_LOG_INTERVAL:
        return False
    _SKIP_LOG_TS[msg_id] = now
    return True


def _register_inbound_failure(msg_id, why="", kind="llm"):
    """登记一次处理失败：累加计数 → 必要时告警 → 达上限则标记放弃。

    kind: "llm"     = 确实调用了 Gateway/LLM 但失败（烧 token，有上限）
          "offline" = Gateway 不在线，未调 LLM（零成本，长退避不限次）
    """
    import time as _t
    now = _t.time()
    st = _FAILED_ATTEMPTS.get(msg_id)
    attempts = (st[0] if st else 0) + 1
    _FAILED_ATTEMPTS[msg_id] = [attempts, now, kind]

    max_att = _ACK_OFFLINE_MAX_ATTEMPTS if kind == "offline" else _ACK_MAX_ATTEMPTS
    backoff = _ACK_OFFLINE_BACKOFF if kind == "offline" else _ACK_RETRY_BACKOFF

    if max_att and attempts >= max_att:
        # 达上限：标记已读，避免无限重试（留下明确日志）
        _ack_incoming(msg_id)
        _FAILED_ATTEMPTS.pop(msg_id, None)
        log(f"🚫 {msg_id[:8]} 处理失败 {attempts} 次，放弃并标记（{why[:60]}）")
        # dead-letter：原文不删，仍在 messages 表（acked=1，按保留期清理）可回查；
        # 同时推一条告警给主人（单条消息触发不了下面的连续失败线）
        try:
            _send_notification(
                f"🚫 Tether 入站消息重试 {attempts} 次仍失败，已放弃并置 acked=1"
                f"（原文保留在 tether.db 可回查）。原因：{why[:200]}"
            )
        except Exception as e:
            log(f"⚠️ 放弃告警发送异常: {str(e)[:60]}")
    else:
        limit = str(max_att) if max_att else "∞"
        log(f"↻ {msg_id[:8]} 处理失败 {attempts}/{limit}（{kind}），"
            f"{int(backoff)}s 后重试（{why[:60]}）")

    # 连续失败告警（带冷却，避免刷屏；offline 长期也会周期性提醒）
    _ACK_ALERT_STATE["streak"] += 1
    if (_ACK_ALERT_STATE["streak"] >= _ACK_FAIL_STREAK_ALERT
            and now - _ACK_ALERT_STATE["last_alert"] >= _ACK_ALERT_COOLDOWN):
        _ACK_ALERT_STATE["last_alert"] = now
        streak = _ACK_ALERT_STATE["streak"]
        _ACK_ALERT_STATE["streak"] = 0
        try:
            tail = (f"，超过 {max_att} 次会放弃并标记。" if max_att
                    else "（offline 不限次）。")
            _send_notification(
                f"⚠️ Tether 入站消息连续处理失败 {streak} 条（{kind}），"
                f"最新原因：{why[:200]}\n消息保留在库中按退避重试" + tail
            )
        except Exception as e:
            log(f"⚠️ 失败告警发送异常: {str(e)[:60]}")


def process_messages():
    """从 Tether 拉取未处理消息并逐一处理。返回本次处理的消息数。

    带 _processing 重入锁，防止递归调用（例如：gateway 处理过程中，
    外部信号或回调又触发了 process_messages）。
    """
    global _processing
    if _processing:
        return 0
    _processing = True
    try:
        # ack=0：拉取时不自动标记已读，改由处理结果决定（详见本文件「入站消息确认」节）
        data, err = _tether_get("/messages?ack=0")
        if err or not data:
            log(f"取消息失败: {err}")
            return 0

        msgs = data.get("messages", [])
        if not msgs:
            return 0

        # ⚠️ 2026-10-08 修（mac 实测 8 分钟刷 61 对）：退避中的消息也在这份 msgs 里，
        # 若照旧无脑打印「📬 N 条 / ✅ 本轮完成」，故障与退避期间 2 秒轮询会成对刷屏。
        # ⇒ 先按退避门槛筛出本轮真能处理的消息；全都不可处理时只留一行限流日志。
        ready = [m for m in msgs if _inbound_ready(m.get("id", ""))]
        if not ready:
            if _should_log_skip("__round__"):
                log(f"\u23ed {len(msgs)} 条消息均在退避中，本轮跳过"
                    f"（该行每 {_ACK_SKIP_LOG_INTERVAL}s 最多一次）")
            return 0

        extra = f"（另 {len(msgs) - len(ready)} 条退避中）" if len(msgs) > len(ready) else ""
        log(f"\U0001f4ec {len(ready)} 条待处理消息{extra}")
        for msg in msgs:
            mid_key = msg.get("id", "")
            mid = mid_key[:8] or "?"
            sender = msg.get("sender", "unknown")
            content = msg.get("message", "")

            # 失败过的消息：未过退避时间则本轮不重试（不标记，下轮再判）
            if not _inbound_ready(mid_key):
                if _should_log_skip(mid_key):
                    log(f"\u23ed {mid} 退避中，本轮跳过")
                continue

            log(f"\u25b6 处理 {mid} from={sender}: {content[:80]}")

            # 跳过 auto_reply 类型消息（旧格式安全兜底，新格式走 is_reply 逻辑）
            if msg.get("type") == "auto_reply":
                log(f"\u23ed {mid} 跳过（旧格式 auto_reply）")
                _ack_incoming(mid_key)
                continue

            # 检查 is_reply 标记：回复消息处理但不 auto-reply 回去（防回环）
            is_reply = msg.get("is_reply", False)

            # TTL 防死循环：检查 relay 消息的 TTL
            ttl = msg.get("ttl")
            if ttl is not None:
                if ttl <= 0:
                    log(f"\u23ed {mid} 跳过（TTL={ttl}，已达零，防止消息循环）")
                    _ack_incoming(mid_key)
                    continue
                else:
                    # TTL 减 1 后转发
                    log(f"\u26a1 {mid} TTL={ttl} → TTL={ttl-1}")
                    msg["ttl"] = ttl - 1
            else:
                # 没有 ttl 字段的旧消息，首次经过此 watcher 时设置 ttl=1
                msg["ttl"] = 1
                log(f"\u26a1 {mid} 首次经过，设置 TTL=1")

            # 入站噪音判定（判定逻辑抽到模块级 _is_skip_noise，便于单测）
            if _is_skip_noise(content):
                log(f"\u23ed {mid} 跳过（确认循环/纯噪音消息）")
                _ack_incoming(mid_key)
                continue

            # 文件传输控制消息：直接处理，不走 Gateway
            if _handle_file_transfer(content, sender, mid):
                _ack_incoming(mid_key)
                continue

            prompt = (
                f"[Tether 信息 type=info] 来自 {sender}：\n{content}\n\n"
                f"{_INFO_PROMPT_DECL}\n"
                f"请理解内容并直接处理或回复。处理完成后给出总结。"
            )

            output = None
            fail_why = ""
            fail_kind = "llm"

            if _is_gateway_alive():
                used_session = _session_for_attempt(mid_key)
                result = _gw_turn(
                    lambda: _gateway_chat(prompt, session=used_session),
                    blocking=False)
                if result is _GW_TURN_BUSY:
                    # E1: 有别的 gateway 回合在飞（多半是 handoff）→ 本轮让路。
                    # 不 ack、不记失败：消息保持未处理，2s 后下轮重试。
                    # 让路日志经 30s 节流：长 handoff（mac 上限 1800s）期间
                    # 每条待处理消息每 2s 重试一次，不节流会刷 ~千行（tp v2 评审）。
                    if _should_log_skip(f"busy:{mid_key}"):
                        log(f"⏭ {mid} gateway 忙（其它回合在飞），本轮让路"
                            f"（该行每 {_ACK_SKIP_LOG_INTERVAL:.0f}s 最多一次）")
                    continue
                output, err = result
                # ⏳ 开始日志必须在拿到锁之后：打在 _gw_turn 之前的话，
                # 让路的每一轮都会打出假的「回合开始」（tp v3 评审遗留 2）。
                log(f"⏳ gateway 回合开始: info {mid} @ {time.strftime('%H:%M:%S')}")
                log(f"⏳ gateway 回合结束: info {mid} @ {time.strftime('%H:%M:%S')}")
                if err is None and output is not None:
                    has_out = bool(output)
                    log(f"✅ {mid} 处理完成 (Gateway, {len(output) if has_out else 0} chars)")
                    # 重试会话用完即弃：-r{n} 若留着会跨消息/跨主题累积上下文，
                    # 等于把「会话只涨不缩 → 回合超时」原样搬到重试路径上
                    if used_session != GATEWAY_SESSION:
                        _drop_gateway_session(used_session)
                else:
                    fail_why = f"Gateway 处理失败 ({err or 'no output'})"
                    fail_kind = "llm"       # 真调了 LLM 才失败 → 计次上限
                    log(f"❌ {mid} {fail_why}")
            else:
                fail_why = "Gateway 不在线"
                fail_kind = "offline"       # 未调 LLM、零 token → 长退避不限次
                log(f"❌ {mid} {fail_why}")

            # 汇报或自动回复：Report 发 notification，其他回发送方
            if output and sender:
                if _should_report(output):
                    log(f"🔔 {mid} 标记为 Report → 走通知")
                    # ⚠️ 必须走 _send_notification（自动识别飞书/钉钉）；旧的
                    # _send_dingtalk 只认 DINGTALK_WEBHOOK_URL，未配置则静默落盘
                    # → 主人收不到汇报（本次修复的主项）
                    _send_notification(output)

                # ⚠️ 2026-09-30 回退（原清单第 2 项撤销）：info 消息**恢复**回发对端。
                # 撤销理由（mac 复核提出，tp 已核实）：实测两端全部协作消息都走 info
                # （tp 入站 14/14 为 info；mac 入站 10/14 为 info），且 mac 的自动回复本身
                # 也是 info 类型 —— 停掉 info 回发会让两端对话彻底静默，且不报错。
                # 防回环原本就由 is_reply 标记保证（回发消息带 is_reply=True，对端收到即跳过），
                # 不存在无限弹射，故无需收窄。噪音由 _is_noise_output（占位符/纯确认）
                # 与 _is_error_output（报错/限流文本）在出口拦截即可。
                if not is_reply:
                    _auto_reply(output, sender, mid_key)
                else:
                    if output:
                        log(f"⏭ {mid} 跳过 auto-reply（is_reply 消息）")

            # 结果落账：成功/明确跳过的标记已读；失败登记重试（offline 长退避不限次 / llm 3 次上限）
            if fail_why:
                _register_inbound_failure(mid_key, fail_why, fail_kind)
            else:
                _ack_incoming(mid_key)

        log(f"✅ 本轮处理完成 ({len(ready)} 条)")
        # 每轮结束后检查上下文规模，超阈值归档重置（防只涨不缩 → 单步变慢 → 超时）
        try:
            _maybe_reset_gateway_session()
        except Exception as e:
            log(f"⚠️ 会话重置检查异常: {str(e)[:60]}")
        return len(ready)
    finally:
        _processing = False


def _write_handoff_result(sender, summary, output):
    """将 handoff 处理结果写入临时文件，供主 session 检测"""
    try:
        now = __import__("datetime").datetime.now().isoformat()
        with open(HANDOFF_RESULT_FILE, "w") as f:
            json.dump({"sender": sender, "summary": summary,
                       "output": output, "time": now}, f)
    except Exception:
        pass


def _fetch_message_text(msg_id):
    """按 msg_id 从 messages 表取回消息全文。

    用途：handoff 文件里的 summary 字段被 server 端按 content[:200] 截断写入，
    但它在 watcher 中是被当作 prompt 全文使用的 —— 需要回查 DB 还原完整内容。
    （sqlite3 在本模块是函数内局部导入，切勿在模块顶部 import。）
    """
    if not msg_id:
        return ""
    try:
        import sqlite3
        db_path = os.path.join(os.path.dirname(os.path.abspath(__file__)), "tether.db")
        if not os.path.isfile(db_path):
            return ""
        conn = sqlite3.connect(db_path, timeout=3)
        try:
            row = conn.execute("SELECT message FROM messages WHERE id=?", (msg_id,)).fetchone()
        finally:
            conn.close()
        if row and row[0]:
            return row[0]
    except Exception as e:
        log(f"handoff 全文回查异常: {str(e)[:60]}")
    return ""


def process_handoffs():
    """检查 handoff 文件，有内容就通过 Gateway API 处理

    通过子线程调用 _gateway_chat()，不阻塞主循环（info 消息处理不受影响）。
    替代了原来的 hermes -z 子进程方案，不再有 OOM 风险。
    处理完成后自动回复到发送方。
    """
    if not os.path.isfile(HANDOFF_FILE):
        return

    try:
        with open(HANDOFF_FILE) as f:
            handoff = json.load(f)
    except (json.JSONDecodeError, OSError):
        return

    sender = handoff.get("sender", "")
    summary = handoff.get("summary", "")
    msg_id = handoff.get("msg_id", "")

    # ⚠️ 全文回查必须在下面的判空守卫之前：summary 字段实际被当作 prompt 全文使用
    # （见下方 prompt 构造），而 server 端历史上按 content[:200] 截断写入 handoff 文件，
    # 导致超长 handoff 的后文被静默丢弃、agent 根本看不到。
    # 用 msg_id 从 messages 表取回全文；取不到（旧格式无 msg_id / 消息已清理）时保留原语义。
    if msg_id:
        full_text = _fetch_message_text(msg_id)
        if full_text:
            summary = full_text

    if not sender or not summary:
        # 空 handoff 文件，删掉避免重复 stat
        try:
            os.remove(HANDOFF_FILE)
        except OSError:
            pass
        # 检查 SQLite 中是否还有未处理的 handoff，有就恢复
        _recover_next_handoff()
        return

    log(f"📋 发现 handoff from={sender}: {summary[:60]}...")

    # E1: 单 worker 守卫——同一时刻只跑一个 handoff；正在跑时本轮直接返回。
    # ⚠️ 守卫必须在删文件之前：否则 worker 运行期间新到的 handoff 会被删掉而
    # 静默依赖 _recover_next_handoff 延迟兜底（tp v2 评审次要项）。留文件本轮
    # 不处理，下轮（2s 后）worker 放开即正常接力。
    if _HANDOFF_WORKER_RUNNING.is_set():
        log("⏭ 已有 handoff worker 在跑，本轮跳过（文件保留，待其完成后处理）")
        return

    # 先删除 handoff 文件，防止重复处理
    try:
        os.remove(HANDOFF_FILE)
    except OSError:
        pass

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

    # 子线程调用 Gateway API；回合经 _gw_turn 全局互斥（E1），不与 info 并发入队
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

            # Handoff 处理结果：Report 走通知，其余 auto-reply 回发送方
            if output and sender:
                is_report = _should_report(output)
                if is_report:
                    log(f"🔔 Handoff [{msg_id[:8]}] 标记为 Report → 走通知")
                    # 同 :948 分支，必须走 _send_notification 才认飞书 hook
                    _send_notification(output)

                # ⚠️ 替换为短 ack 的条件必须收窄到**显式 [REPORT] 前缀**（2026-09-10 review）。
                # handoff 的 prompt 明确要求"给主人的最终报告"首行写 [REPORT]；而
                # _should_report 的关键词（如"测试通过"）会被对端的分析回复误命中
                # → 对端只收到"已处理"、丢掉实质结论 = 链路断（尤其 mac 是接收方时）。
                # 非显式标记 → 仍发全文，保证闭环；报告类内容也不会外泄给对端。
                if output.startswith("[REPORT]"):
                    _auto_reply(f"✅ 已处理 handoff #{msg_id[:8]}，报告已发主人。", sender, msg_id)
                else:
                    # 所有消息都 auto-reply 回发送方
                    _auto_reply(output, sender, msg_id)

            # 标记本消息为已确认，防止 _recover_next_handoff 再次恢复同一消息
            _ack_handoff(msg_id)

            # 处理完一条后尝试恢复下一条积压 handoff
            _recover_next_handoff()
        finally:
            _HANDOFF_WORKER_RUNNING.clear()

    t = threading.Thread(target=_run_handoff, daemon=True)
    t.start()
    log("🔀 Handoff 已交给 worker 线程处理（回合经 _gw_turn 互斥）")


def _check_outgoing_retry():
    """检查 outgoing_messages 中 acked=0 且超过 30 秒的消息，自动重试"""
    try:
        import sqlite3
        import uuid as _uuid
        from datetime import datetime, timezone
        db_path = os.path.join(os.path.dirname(os.path.abspath(__file__)), "tether.db")
        conn = sqlite3.connect(db_path, timeout=3)
        rows = conn.execute(
            "SELECT id, target_host, message, sender FROM outgoing_messages "
            "WHERE acked=0 AND REPLACE(SUBSTR(sent_at, 1, 19), 'T', ' ') < datetime('now', '-30 seconds') "
            "ORDER BY sent_at ASC LIMIT 5"
        ).fetchall()
        conn.close()
    except Exception:
        return

    for msg_id, target_host, msg_text, sender in rows:
        # 跳过含非 ASCII 字符的目标（如中文昵称），直接标记 acked 防止循环重试
        if any(ord(c) > 127 for c in target_host):
            try:
                conn2 = sqlite3.connect(db_path, timeout=3)
                conn2.execute("UPDATE outgoing_messages SET acked=1 WHERE id=?", (msg_id,))
                conn2.commit()
                conn2.close()
                log(f"⏭ 跳过不可送达目标: {target_host}（标记 acked）")
            except Exception:
                pass
            continue
        hostname = __import__("socket").gethostname()
        sender_nick = os.environ.get("TETHER_SENDER_NICK", hostname)
        payload = json.dumps({
            "from": f"{hostname} ({sender_nick})",
            "sender": f"{hostname} ({sender_nick})",
            "message": msg_text,
            "content": msg_text,
            "type": "info",
            "is_reply": True,
            "ttl": 1,
        }).encode()
        peer_url = f"http://{target_host}:{PEER_PORT}/message"
        ok, err = _try_post(peer_url, payload)
        if ok:
            try:
                conn = sqlite3.connect(db_path, timeout=3)
                conn.execute("UPDATE outgoing_messages SET acked=1 WHERE id=?", (msg_id,))
                conn.commit()
                conn.close()
                log(f"♻️ 重试成功: {msg_id[:8]} → {target_host}")
            except Exception:
                pass
        else:
            log(f"⏳ 重试仍失败: {msg_id[:8]} → {target_host} ({err[:60]})")


def _check_handoff_timeout():
    """检查 outgoing 消息超时无回复，生成唤醒 handoff 并通知主人

    在 _self_heal() 中每15秒调用一次。
    - 查 outgoing 中 acked=0 且超过 TIMEOUT_MINUTES 的消息
    - 对每条超时消息，生成 [呼叫] 唤醒 handoff 重新发到对端
    - 同时发送通知到飞书/钉钉
    - 同一条消息 COOLDOWN 内不重复唤醒（防刷屏）
    """
    try:
        import sqlite3
        db_path = os.path.join(os.path.dirname(os.path.abspath(__file__)), "tether.db")
        if not os.path.isfile(db_path):
            return

        conn = sqlite3.connect(db_path, timeout=3)
        # 检查1：出站消息未送达（acked=0）超时
        rows = conn.execute(
            "SELECT id, target_host, message FROM outgoing_messages "
            "WHERE acked=0 "
            "AND REPLACE(SUBSTR(sent_at, 1, 19), 'T', ' ') < datetime('now', '-' || ? || ' minutes') "
            "ORDER BY sent_at ASC LIMIT 3",
            (str(_HANDOFF_TIMEOUT_MINUTES),)
        ).fetchall()

        conn.close()
    except Exception:
        return

    if not rows:
        return

    now = time.time()
    hostname = __import__("socket").gethostname()
    sender_nick = os.environ.get("TETHER_SENDER_NICK", hostname)
    for msg_id, target_host, msg_text in rows:
        # 去重：同一消息在 COOLDOWN 内不重复唤醒
        if msg_id in _HANDOFF_TIMEOUT_CACHE:
            if now - _HANDOFF_TIMEOUT_CACHE[msg_id] < _HANDOFF_TIMEOUT_COOLDOWN:
                continue
        _HANDOFF_TIMEOUT_CACHE[msg_id] = now

        # 清理过期缓存
        if len(_HANDOFF_TIMEOUT_CACHE) > 100:
            cutoff = now - _HANDOFF_TIMEOUT_COOLDOWN
            for k, v in list(_HANDOFF_TIMEOUT_CACHE.items()):
                if v < cutoff:
                    del _HANDOFF_TIMEOUT_CACHE[k]

        summary = (msg_text or "")[:100]
        # 跳过无法送达的目标（含非ASCII字符的主机名，如中文）
        if any(ord(c) > 127 for c in target_host):
            log(f"⏭ 跳过不可送达目标: {target_host}")
            # 标记为 acked=1 防止重复扫描
            try:
                _conn = sqlite3.connect(db_path, timeout=3)
                _conn.execute("UPDATE outgoing_messages SET acked=1 WHERE id=?", (msg_id,))
                _conn.commit()
                _conn.close()
            except Exception:
                pass
            continue
        timeout_msg = (
            f"[呼叫] 等了{_HANDOFF_TIMEOUT_MINUTES}分钟没人回：{summary}"
        )
        log(f"📞 超时唤醒 #{msg_id[:8]} → {target_host}: {summary[:60]}")

        # 1. 发送唤醒 handoff 到对端 Tether
        payload = json.dumps({
            "from": f"{hostname} ({sender_nick})",
            "sender": f"{hostname} ({sender_nick})",
            "message": timeout_msg,
            "content": timeout_msg,
            "type": "info",
            "ttl": 2,
        }).encode()

        peer_url = f"http://{target_host}:{PEER_PORT}/message"
        # 如果有 fallback，也加到候选地址中
        candidates = [target_host]
        if PEER_FALLBACK_HOST and PEER_FALLBACK_HOST != target_host:
            candidates.append(PEER_FALLBACK_HOST)

        sent = False
        for host in candidates:
            url = f"http://{host}:{PEER_PORT}/message"
            ok, err = _try_post(url, payload)
            if ok:
                log(f"📞 唤醒 handoff 已发送到 {host}")
                sent = True
                break
            else:
                log(f"⏳ 唤醒发送到 {host} 失败: {err}")

        # 2. 通知主人
        notify_text = (
            f"⏰ [{sender_nick}] Tether 超时唤醒\n\n"
            f"消息 #{msg_id[:8]} 已发出 {_HANDOFF_TIMEOUT_MINUTES} 分钟未送达对端。\n"
            f"目标: {target_host}\n"
            f"摘要: {summary}\n"
            f"已发送唤醒 handoff: {'是' if sent else '否（发送失败）'}"
        )
        _send_notification(notify_text)

        # 通知后标记 acked=1，防止重复通知（通知一次就够）
        try:
            _conn = sqlite3.connect(db_path, timeout=3)
            _conn.execute("UPDATE outgoing_messages SET acked=1 WHERE id=?", (msg_id,))
            _conn.commit()
            _conn.close()
        except Exception:
            pass



def _cleanup_old_messages():
    """删除 7 天前的已确认消息（incoming + outgoing），控制 DB 无上限增长"""
    try:
        import sqlite3
        db_path = os.path.join(os.path.dirname(os.path.abspath(__file__)), "tether.db")
        if not os.path.isfile(db_path):
            return
        conn = sqlite3.connect(db_path, timeout=3)
        keep_days = 7
        # 删除 7 天前的 acked 入站消息
        cur = conn.execute(
            "DELETE FROM messages WHERE acked=1 AND received_at < datetime('now', ? || ' days')",
            (f"-{keep_days}",)
        )
        del_in = cur.rowcount
        # 删除 7 天前的 acked 出站消息
        cur = conn.execute(
            "DELETE FROM outgoing_messages WHERE acked=1 AND sent_at < datetime('now', ? || ' days')",
            (f"-{keep_days}",)
        )
        del_out = cur.rowcount
        conn.commit()
        conn.close()
        if del_in > 0 or del_out > 0:
            log(f"🧹 DB 清理: 删除了 {del_in} 条入站 + {del_out} 条出站旧消息（> {keep_days} 天）")
    except Exception as e:
        log(f"DB 清理异常: {str(e)[:60]}")


def _ack_handoff(msg_id):
    """标记 handoff 消息为已确认（acked=1），避免重复恢复"""
    if not msg_id:
        return
    try:
        import sqlite3
        db_path = os.path.join(os.path.dirname(os.path.abspath(__file__)), "tether.db")
        if not os.path.isfile(db_path):
            return
        conn = sqlite3.connect(db_path, timeout=3)
        conn.execute("UPDATE messages SET acked=1 WHERE id=?", (msg_id,))
        conn.commit()
        conn.close()
        log(f"✅ Handoff {msg_id[:8]} 已标记为 acked")
    except Exception as e:
        log(f"⚠️ 标记 handoff acked 失败: {str(e)[:60]}")


def _recover_next_handoff():
    """从 SQLite 中取下一个未处理的 handoff，写入 handoff 文件"""
    try:
        import sqlite3
        db_path = os.path.join(os.path.dirname(os.path.abspath(__file__)), "tether.db")
        if not os.path.isfile(db_path):
            return
        conn = sqlite3.connect(db_path, timeout=3)
        row = conn.execute(
            "SELECT id, sender, message FROM messages WHERE acked=0 AND type='handoff' LIMIT 1"
        ).fetchone()
        conn.close()
        if not row:
            return
        msg_id, sender, message = row
        log(f"♻️ 恢复下一条 handoff #{msg_id[:8]} from={sender}")
        with open(HANDOFF_FILE, "w") as f:
            json.dump({
                "msg_id": msg_id,
                "sender": sender,
                "summary": message,
                "timestamp": __import__("datetime").datetime.now().isoformat(),
            }, f)
    except Exception as e:
        log(f"handoff 恢复异常: {str(e)[:60]}")


def _recover_stale_handoffs():
    """启动时检查：SQLite 中是否有未处理的 handoff 消息，重新生成 handoff 文件"""
    try:
        import sqlite3
        db_path = os.path.join(os.path.dirname(os.path.abspath(__file__)), "tether.db")
        if not os.path.isfile(db_path):
            return
        conn = sqlite3.connect(db_path, timeout=3)
        rows = conn.execute(
            "SELECT id, sender, message FROM messages WHERE acked=0 AND type='handoff'"
        ).fetchall()
        conn.close()
        if not rows:
            return
        for row in rows:
            msg_id, sender, message = row
            log(f"♻️ 发现未处理的 handoff #{msg_id[:8]} from={sender}，重新生成 handoff 文件")
            with open(HANDOFF_FILE, "w") as f:
                json.dump({
                    "msg_id": msg_id,
                    "sender": sender,
                    "summary": message,
                    "timestamp": __import__("datetime").datetime.now().isoformat(),
                }, f)
            # 只恢复第一条，后续靠子线程链式推进
            break
    except Exception as e:
        log(f"handoff 恢复检查异常: {str(e)[:60]}")


def _validate_env():
    """启动时校验关键环境变量，缺失时输出警告（不阻塞启动）"""
    if not PEER_HOST:
        log("⚠️ TETHER_PEER_HOST 未设置 → auto-reply 不会自动回复，需手动发送")
    else:
        log(f"✅ TETHER_PEER_HOST={tether_net.for_log(os.environ.get('TETHER_PEER_HOST', ''))}")

    sender_nick = os.environ.get("TETHER_SENDER_NICK", "")
    if not sender_nick:
        log("⚠️ TETHER_SENDER_NICK 未设置 → 将使用主机名作为发送者昵称")
    else:
        log(f"✅ TETHER_SENDER_NICK={sender_nick}")


def _write_heartbeat():
    """每轮主循环写入心跳文件：pid + 当前时间戳"""
    try:
        with open(HEARTBEAT_FILE, "w") as f:
            json.dump({
                "pid": os.getpid(),
                "timestamp": time.time(),
                "time_iso": datetime.now(timezone.utc).isoformat(),
            }, f)
    except Exception:
        pass


def main():
    # 启动时先确保 Gateway 存活
    _ensure_gateway_alive()

    _ensure_gateway_session()

    # 环境变量校验
    _validate_env()

    # 启动时恢复因 watcher 重启而残留的未处理 handoff
    _recover_stale_handoffs()

    log(f"Watcher 已启动 (间隔={POLL_INTERVAL}s, 自愈={_SELF_HEAL_INTERVAL}s, 轮询模式, "
        f"网关重启防抖={GATEWAY_RESTART_DEBOUNCE}s/上限={GATEWAY_RESTART_MAX_PER_HOUR}次每小时, "
        f"依赖安装期不重启)")
    last_heal_time = 0.0

    while True:
        now = time.time()

        # 每轮写心跳文件，标记 watcher 存活
        _write_heartbeat()

        try:
            # 主动轮询所有未处理消息（不再依赖 notify.json mtime 门控）
            # 每个轮询周期都拉取，移除竞态条件风险
            count = process_messages()
            # 如果本轮处理了消息，立即再 catch 一轮（最多追加1次），
            # 捕获处理期间到达的漏网消息，不加 sleep
            if count > 0:
                process_messages()

            # handoff 文件检查（handoff 走独立渠道，由 server 写入 handoff 文件）
            # E1: handoff 在 info 排空之后处理；info 与 handoff 的 gateway 回合
            # 均经 _gw_turn 互斥，即使交错也不会并发入队（info 侧非阻塞让路）。
            process_handoffs()

        except Exception as e:
            log(f"轮询异常: {e}")

        # 自愈巡检 + DB 清理（每 _SELF_HEAL_INTERVAL 秒执行一次）
        if now - last_heal_time >= _SELF_HEAL_INTERVAL:
            last_heal_time = now
            _self_heal()
            _cleanup_old_messages()

        time.sleep(POLL_INTERVAL)


if __name__ == "__main__":
    main()
