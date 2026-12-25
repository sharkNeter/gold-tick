# -*- coding: utf-8 -*-
"""
现货黄金 · 实时金价监控
--------------------------------------------------
数据源：金投网 行情接口（现货黄金，人民币元/克）
        https://api.jijinhao.com/quoteCenter/realTime.htm?codes=JO_92233&isCalc=true

行为：
  1. 服务启动后立即采集一次
  2. 之后每个整点自动采集一次（每小时一条记录）
  3. 页面点「立即查询」随时采集一条
  4. 所有记录持久化到 data/records.json，用于绘制走势图
"""

import json
import os
import re
import socket
import sys
import threading
import time
import traceback
import urllib.parse
import urllib.request
import webbrowser
from datetime import datetime, timedelta
from http.server import SimpleHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import urlparse

# ---------------------------------------------------------------- 基础配置

BASE_DIR = os.path.dirname(os.path.abspath(__file__))
PUBLIC_DIR = os.path.join(BASE_DIR, "public")
DATA_DIR = os.path.join(BASE_DIR, "data")
RECORD_FILE = os.path.join(DATA_DIR, "records.json")
CONFIG_FILE = os.path.join(DATA_DIR, "config.json")
LOG_FILE = os.path.join(DATA_DIR, "server.log")

HOST = "127.0.0.1"
PORT = 8899

QUOTE_URL = "https://api.jijinhao.com/quoteCenter/realTime.htm?codes=JO_92233&isCalc=true"
PUSHPLUS_URL = "https://www.pushplus.plus/send"
HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
        "(KHTML, like Gecko) Chrome/126.0 Safari/537.36"
    ),
    "Referer": "https://quote.cngold.org/gjs/gjhj_xhhj.html?key=au",
    "Accept": "*/*",
}

DEFAULT_CONFIG = {
    "channel": "wecom_bot",         # 推送通道：wecom_bot（群机器人）| wecom（应用消息）| pushplus
    "wecom_bot_webhook": "",        # 群机器人 Webhook 地址（或其中的 key）
    "pushplus_token": "",           # PushPlus 的 token
    "wecom_corpid": "",             # 企业微信 企业ID
    "wecom_secret": "",             # 企业微信 应用 Secret
    "wecom_agentid": "",            # 企业微信 应用 AgentId
    "wecom_touser": "@all",         # 接收人 UserID，@all 表示应用可见范围内所有人
    "push_enabled": True,           # 是否开启定时推送
    "push_times": ["10:00", "17:00"],  # 每天推送时刻
    "last_push": None,              # 最近一次推送时间
    "monitor_enabled": True,        # 自动监控总开关（整点采集 + 定时推送）
}

MAX_RECORDS = 6000          # 记录上限，超出后丢弃最早的数据
_lock = threading.Lock()
_next_run_at = None         # 下一次自动采集时间（datetime）
_next_push_at = None        # 下一次推送时间（datetime）
_wake = threading.Event()   # 配置变更时唤醒调度线程重新计算
_last_tick = 0.0            # 调度线程最后一次心跳（time.time()）
_scheduler_thread = None    # 调度线程引用，供看门狗检查


# ---------------------------------------------------------------- 工具函数

def log(msg):
    line = f"[{datetime.now():%Y-%m-%d %H:%M:%S}] {msg}"
    try:
        if sys.stdout is not None:      # pythonw 下 stdout 为 None
            print(line, flush=True)
    except Exception:
        pass
    try:
        if os.path.exists(LOG_FILE) and os.path.getsize(LOG_FILE) > 2 * 1024 * 1024:
            os.replace(LOG_FILE, LOG_FILE + ".1")
        os.makedirs(DATA_DIR, exist_ok=True)
        with open(LOG_FILE, "a", encoding="utf-8") as fp:
            fp.write(line + "\n")
    except Exception:
        pass


def now_text():
    return datetime.now().strftime("%Y-%m-%d %H:%M:%S")


def fetch_price():
    """向金投网拉取一次现货黄金人民币报价，返回 float（元/克）。"""
    req = urllib.request.Request(QUOTE_URL, headers=HEADERS)
    with urllib.request.urlopen(req, timeout=15) as resp:
        text = resp.read().decode("utf-8", "ignore")

    match = re.search(r"quote_json\s*=\s*(\{.*\})", text, re.S)
    if not match:
        raise RuntimeError("接口返回格式异常，未找到 quote_json")

    payload = json.loads(match.group(1))
    quote = payload.get("JO_92233")
    if not isinstance(quote, dict):
        raise RuntimeError("接口未返回 JO_92233（现货黄金）数据")

    price = quote.get("q63")
    try:
        price = float(price)
    except (TypeError, ValueError):
        raise RuntimeError(f"现价字段异常：{price!r}")

    if price <= 0:
        raise RuntimeError(f"现价无效：{price}")

    return round(price, 2)


def load_records():
    if not os.path.exists(RECORD_FILE):
        return []
    try:
        with open(RECORD_FILE, "r", encoding="utf-8") as fp:
            data = json.load(fp)
        records = data.get("records", [])
        return records if isinstance(records, list) else []
    except Exception as exc:  # 文件损坏时不阻塞服务
        log(f"读取历史记录失败，将以空列表继续：{exc}")
        return []


def save_records(records):
    os.makedirs(DATA_DIR, exist_ok=True)
    tmp = RECORD_FILE + ".tmp"
    with open(tmp, "w", encoding="utf-8") as fp:
        json.dump({"records": records}, fp, ensure_ascii=False, separators=(",", ":"))
    os.replace(tmp, RECORD_FILE)


def record_once(source="manual"):
    """
    采集一次并落库。
    返回 (record, error_message)，二者必有一个为 None。
    """
    try:
        price = fetch_price()
    except Exception as exc:
        log(f"采集失败（{source}）：{exc}")
        return None, str(exc)

    now = datetime.now()
    record = {
        "t": now.strftime("%Y-%m-%d %H:%M:%S"),
        "ts": int(now.timestamp() * 1000),
        "price": price,
    }

    with _lock:
        records = load_records()
        records.append(record)
        if len(records) > MAX_RECORDS:
            records = records[-MAX_RECORDS:]
        save_records(records)

    log(f"已记录（{source}）：{price:.2f} 元/克")
    return record, None


# ---------------------------------------------------------------- 配置读写

def load_config():
    cfg = dict(DEFAULT_CONFIG)
    if os.path.exists(CONFIG_FILE):
        try:
            with open(CONFIG_FILE, "r", encoding="utf-8") as fp:
                saved = json.load(fp)
            if isinstance(saved, dict):
                cfg.update(saved)
        except Exception as exc:
            log(f"读取配置失败，改用默认配置：{exc}")
    return cfg


def save_config(cfg):
    os.makedirs(DATA_DIR, exist_ok=True)
    tmp = CONFIG_FILE + ".tmp"
    with open(tmp, "w", encoding="utf-8") as fp:
        json.dump(cfg, fp, ensure_ascii=False, indent=2)
    os.replace(tmp, CONFIG_FILE)


def mask_token(token):
    """返回脱敏后的 token，避免页面/截图泄露。"""
    if not token:
        return ""
    if len(token) <= 8:
        return token[:1] + "*" * max(1, len(token) - 1)
    return token[:4] + "*" * (len(token) - 8) + token[-4:]


# ---------------------------------------------------------------- 微信推送
# 由用户主动开启：token 存在 data/config.json，页面设置里填写。
# 关闭 push_enabled 或清空 token 即完全停止外发。

def parse_push_times(cfg):
    """把 ["10:00","17:00"] 解析成 [(10,0),(17,0)]。"""
    times = []
    for item in cfg.get("push_times") or []:
        try:
            hour, minute = str(item).strip().split(":")
            hour, minute = int(hour), int(minute)
            if 0 <= hour < 24 and 0 <= minute < 60:
                times.append((hour, minute))
        except (ValueError, TypeError):
            continue
    return sorted(set(times)) or [(10, 0), (17, 0)]


def build_push_message():
    """组装推送正文（纯文本，企业微信与 PushPlus 通用），无记录时返回 None。"""
    records = load_records()
    if not records:
        return None

    latest = records[-1]
    prev = records[-2] if len(records) > 1 else None
    today = datetime.now().strftime("%Y-%m-%d")
    today_prices = [r["price"] for r in records if r["t"].startswith(today)]

    lines = [f"【现货黄金】{latest['price']:.2f} 元/克", ""]

    if prev:
        diff = latest["price"] - prev["price"]
        if abs(diff) < 0.005:
            lines.append("较上次查询：持平")
        else:
            sign = "+" if diff > 0 else ""
            pct = diff / prev["price"] * 100
            lines.append(f"较上次查询：{sign}{diff:.2f} 元（{sign}{pct:.2f}%）")

    if today_prices:
        lines.append(f"今日最高：{max(today_prices):.2f} 元/克")
        lines.append(f"今日最低：{min(today_prices):.2f} 元/克")
        lines.append(f"今日已记录：{len(today_prices)} 次")

    lines.append("")
    lines.append(f"数据来源：金投网 · 现货黄金")
    lines.append(f"更新时间：{latest['t']}")

    return "\n".join(lines)


# ---------------- 企业微信群机器人 ----------------

WECOM_BOT_URL = "https://qyapi.weixin.qq.com/cgi-bin/webhook/send"


def parse_bot_key(webhook):
    """支持粘贴完整 Webhook 地址，或只粘贴 key。"""
    text = (webhook or "").strip()
    found = re.search(r"[?&]key=([A-Za-z0-9\-_]+)", text)
    if found:
        return found.group(1)
    return text


def wecom_bot_send(webhook, content):
    """群机器人发消息：不需要 access_token、不需要可信IP、不需要企业认证。"""
    key = parse_bot_key(webhook)
    if not key:
        raise RuntimeError("Webhook 地址为空")

    payload = json.dumps({
        "msgtype": "text",
        "text": {"content": content},
    }, ensure_ascii=False).encode("utf-8")

    req = urllib.request.Request(
        f"{WECOM_BOT_URL}?key={urllib.parse.quote(key)}",
        data=payload,
        headers={"Content-Type": "application/json; charset=utf-8"},
        method="POST",
    )
    with urllib.request.urlopen(req, timeout=20) as resp:
        result = json.loads(resp.read().decode("utf-8", "ignore"))

    if result.get("errcode") != 0:
        code = result.get("errcode")
        msg = result.get("errmsg") or "未知错误"
        if code == 93000:
            raise RuntimeError("Webhook 地址无效或机器人已被移除（errcode 93000）")
        if code == 45009:
            raise RuntimeError("发送过于频繁，群机器人限制 20 条/分钟（errcode 45009）")
        raise RuntimeError(f"群机器人发送失败（errcode {code}）：{msg}")
    return result


# ---------------- 企业微信应用消息 ----------------

_wecom_cache = {"token": None, "expire_at": 0.0}
_ip_cache = {"data": None, "at": 0.0}


def fetch_egress_ip():
    """查询本机公网出口 IP（企业微信可信IP 要填的就是这个）。"""
    now = time.time()
    if _ip_cache["data"] and now - _ip_cache["at"] < 300:
        return _ip_cache["data"]

    result = None

    # 主：myip.ipip.net，返回「当前 IP：x.x.x.x  来自于：中国 山东 济南  chinaunicom.com」
    try:
        with urllib.request.urlopen("https://myip.ipip.net", timeout=8) as resp:
            text = resp.read().decode("utf-8", "ignore").strip()
        found = re.search(r"(\d{1,3}(?:\.\d{1,3}){3})", text)
        if found:
            location, isp = "", ""
            tail = re.search(r"来自于[：:]\s*(.+)", text)
            if tail:
                chunks = [c for c in re.split(r"\s{2,}", tail.group(1).strip()) if c]
                if chunks:
                    location = chunks[0]
                    if len(chunks) > 1:
                        isp = chunks[1]
            result = {"ip": found.group(1), "location": location, "isp": isp}
    except Exception as exc:
        log(f"查询出口 IP 失败（ipip）：{exc}")

    # 备：ip-api.com
    if not result:
        try:
            req = urllib.request.Request(
                "http://ip-api.com/json/?lang=zh-CN&fields=status,query,country,regionName,city,isp",
                headers={"User-Agent": HEADERS["User-Agent"]},
            )
            with urllib.request.urlopen(req, timeout=8) as resp:
                data = json.loads(resp.read().decode("utf-8", "ignore"))
            if data.get("status") == "success":
                parts = [data.get("country") or "", data.get("regionName") or "", data.get("city") or ""]
                result = {
                    "ip": data.get("query") or "",
                    "location": " ".join(p for p in parts if p),
                    "isp": data.get("isp") or "",
                }
        except Exception as exc:
            log(f"查询出口 IP 失败（ip-api）：{exc}")

    if result:
        _ip_cache["data"] = result
        _ip_cache["at"] = now
    return result


def wecom_access_token(corpid, secret, force=False):
    """获取并缓存 access_token（官方有效期 7200 秒，提前 5 分钟刷新）。"""
    now = time.time()
    if not force and _wecom_cache["token"] and now < _wecom_cache["expire_at"] - 300:
        return _wecom_cache["token"]

    url = (
        "https://qyapi.weixin.qq.com/cgi-bin/gettoken"
        f"?corpid={urllib.parse.quote(corpid)}&corpsecret={urllib.parse.quote(secret)}"
    )
    with urllib.request.urlopen(url, timeout=15) as resp:
        data = json.loads(resp.read().decode("utf-8", "ignore"))

    if data.get("errcode") != 0:
        code = data.get("errcode")
        msg = data.get("errmsg") or "未知错误"
        if code == 40013:
            raise RuntimeError(f"企业ID 不正确（errcode 40013）：{msg}")
        if code == 40001:
            raise RuntimeError(f"Secret 不正确（errcode 40001）：{msg}")
        if code == 60020:
            raise RuntimeError(
                "调用 IP 不在企业可信IP 名单（errcode 60020）。"
                "请在「企业微信管理后台 → 应用管理 → 你的应用 → 企业可信IP」里加上本机公网 IP"
            )
        raise RuntimeError(f"获取 access_token 失败（errcode {code}）：{msg}")

    _wecom_cache["token"] = data["access_token"]
    _wecom_cache["expire_at"] = now + int(data.get("expires_in", 7200))
    return _wecom_cache["token"]


def wecom_send(corpid, secret, agentid, touser, content):
    token = wecom_access_token(corpid, secret)

    payload = json.dumps({
        "touser": touser or "@all",
        "msgtype": "text",
        "agentid": int(agentid),
        "text": {"content": content},
        "safe": 0,
    }, ensure_ascii=False).encode("utf-8")

    url = f"https://qyapi.weixin.qq.com/cgi-bin/message/send?access_token={urllib.parse.quote(token)}"
    req = urllib.request.Request(
        url, data=payload,
        headers={"Content-Type": "application/json; charset=utf-8"},
        method="POST",
    )
    with urllib.request.urlopen(req, timeout=20) as resp:
        result = json.loads(resp.read().decode("utf-8", "ignore"))

    if result.get("errcode") != 0:
        code = result.get("errcode")
        msg = result.get("errmsg") or "未知错误"
        if code == 81013:
            raise RuntimeError("接收人不存在或不在应用可见范围内（errcode 81013）")
        if code == 60020:
            raise RuntimeError("调用 IP 不在企业可信IP 名单（errcode 60020）")
        raise RuntimeError(f"发送失败（errcode {code}）：{msg}")

    # invaliduser 非空说明部分接收人无效
    invalid = result.get("invaliduser")
    if invalid:
        raise RuntimeError(f"以下接收人无效：{invalid}")
    return result


def pushplus_send(token, title, content):
    payload = json.dumps({
        "token": token,
        "title": title,
        "content": content,
        "template": "txt",
    }).encode("utf-8")

    req = urllib.request.Request(
        PUSHPLUS_URL,
        data=payload,
        headers={"Content-Type": "application/json; charset=utf-8"},
        method="POST",
    )
    with urllib.request.urlopen(req, timeout=20) as resp:
        result = json.loads(resp.read().decode("utf-8", "ignore"))

    if result.get("code") != 200:
        raise RuntimeError(result.get("msg") or f"PushPlus 返回异常：{result}")
    return result


def channel_ready(cfg):
    """当前通道是否已配置完整。"""
    channel = cfg.get("channel") or "wecom_bot"
    if channel == "pushplus":
        return bool((cfg.get("pushplus_token") or "").strip())
    if channel == "wecom_bot":
        return bool(parse_bot_key(cfg.get("wecom_bot_webhook")))
    return all([
        (cfg.get("wecom_corpid") or "").strip(),
        (cfg.get("wecom_secret") or "").strip(),
        (cfg.get("wecom_agentid") or "").strip(),
    ])


def push_now():
    """推送一次当前金价，返回 (ok, error)。"""
    cfg = load_config()

    content = build_push_message()
    if content is None:
        return False, "暂无金价记录，无法推送"

    channel = cfg.get("channel") or "wecom_bot"

    try:
        if channel == "pushplus":
            token = (cfg.get("pushplus_token") or "").strip()
            if not token:
                return False, "还没有配置 PushPlus Token"
            records = load_records()
            pushplus_send(token, f"金价 {records[-1]['price']:.2f} 元/克", content)
        elif channel == "wecom_bot":
            webhook = cfg.get("wecom_bot_webhook") or ""
            if not parse_bot_key(webhook):
                return False, "还没有配置群机器人 Webhook"
            wecom_bot_send(webhook, content)
        else:
            corpid = (cfg.get("wecom_corpid") or "").strip()
            secret = (cfg.get("wecom_secret") or "").strip()
            agentid = (cfg.get("wecom_agentid") or "").strip()
            if not (corpid and secret and agentid):
                return False, "还没有配置企业微信（需 企业ID、Secret、AgentId 三项）"
            wecom_send(corpid, secret, agentid, cfg.get("wecom_touser") or "@all", content)
    except Exception as exc:
        log(f"微信推送失败：{exc}")
        return False, str(exc)

    cfg["last_push"] = now_text()
    save_config(cfg)
    log(f"微信推送成功（{channel}）")
    return True, None


# ---------------------------------------------------------------- 定时任务

def next_push_datetime(now, times):
    """算出下一个推送时刻。"""
    candidates = []
    for hour, minute in times:
        moment = now.replace(hour=hour, minute=minute, second=0, microsecond=0)
        if moment <= now:
            moment += timedelta(days=1)
        candidates.append(moment)
    return min(candidates)


def refresh_schedule():
    """配置改动后立即重算下次推送时间，并唤醒调度线程。"""
    global _next_push_at

    cfg = load_config()
    enabled = bool(cfg.get("push_enabled")) and channel_ready(cfg)
    _next_push_at = next_push_datetime(datetime.now(), parse_push_times(cfg)) if enabled else None
    _wake.set()
    return _next_push_at


def set_monitor(enabled):
    """开启/关闭自动监控（整点采集与定时推送）。页面上的总开关。"""
    global _next_run_at, _next_push_at

    cfg = load_config()
    cfg["monitor_enabled"] = bool(enabled)
    save_config(cfg)

    if enabled:
        refresh_schedule()
    else:
        _next_run_at = None
        _next_push_at = None
        _wake.set()

    log("自动监控已开启" if enabled else "自动监控已关闭")
    return bool(enabled)


def scheduler_loop(first_run=True):
    """
    两类定时任务合并在一个循环里：
      - 每小时整点：采集一次并记录
      - 每天 10:00 / 17:00：采集一次并推送到微信
    取两者中更早的那个作为下一次唤醒时间。

    整个循环体外包了 try/except：单次任务失败只记日志，不会让线程退出。
    """
    global _next_run_at, _next_push_at, _last_tick

    if first_run:
        try:
            if load_config().get("monitor_enabled", True):
                record_once("startup")
            else:
                log("自动监控处于关闭状态，跳过启动采集")
        except Exception as exc:
            log(f"启动采集失败：{exc}")

    while True:
        _last_tick = time.time()
        try:
            now = datetime.now()
            cfg = load_config()

            # 总开关关闭：不做任何定时任务，只等待被唤醒
            if not cfg.get("monitor_enabled", True):
                if _next_run_at is not None or _next_push_at is not None:
                    _next_run_at = None
                    _next_push_at = None
                    log("自动监控已关闭，等待重新开启")
                _wake.wait(timeout=2)
                _wake.clear()
                continue

            next_hour = (now + timedelta(hours=1)).replace(minute=0, second=0, microsecond=0)

            push_ready = bool(cfg.get("push_enabled")) and channel_ready(cfg)
            next_push = next_push_datetime(now, parse_push_times(cfg)) if push_ready else None
            _next_push_at = next_push

            gap = (next_push - next_hour).total_seconds() if next_push else 1e9
            if next_push and abs(gap) < 45:
                target, action = min(next_push, next_hour), "collect_and_push"
            elif next_push and gap < 0:
                target, action = next_push, "push"
            else:
                target, action = next_hour, "collect"

            _next_run_at = target
            wait = max(1.0, (target - now).total_seconds())

            if action == "push":
                log(f"下次推送：{target:%Y-%m-%d %H:%M:%S}（{wait / 60:.0f} 分钟后）")
            elif action == "collect_and_push":
                log(f"下次整点采集并推送：{target:%Y-%m-%d %H:%M:%S}（{wait / 60:.0f} 分钟后）")
            else:
                log(f"下次自动查询：{target:%Y-%m-%d %H:%M:%S}（{wait / 60:.0f} 分钟后）")

            # 分段睡眠，避免系统休眠/时间跳变导致长时间不准；
            # 配置变更时 _wake 会被触发，立即重算而不是等下一次醒来
            woke = False
            while True:
                _last_tick = time.time()
                remain = (target - datetime.now()).total_seconds()
                if remain <= 0:
                    break
                if _wake.wait(timeout=min(remain, 30)):
                    _wake.clear()
                    woke = True
                    log("推送配置有变更，重新计算下次执行时间")
                    break

            if woke:
                continue

            if action in ("push", "collect_and_push"):
                record_once("push")
                ok, error = push_now()
                if not ok:
                    log(f"本次推送未成功：{error}")
            else:
                record_once("auto")

        except Exception as exc:
            log(f"调度线程出现异常，5 秒后继续：{exc}")
            traceback.print_exc()
            time.sleep(5)


def start_scheduler(first_run=True):
    """启动调度线程并持有引用，供看门狗检查。"""
    global _scheduler_thread
    _scheduler_thread = threading.Thread(
        target=scheduler_loop, kwargs={"first_run": first_run}, daemon=True, name="scheduler"
    )
    _scheduler_thread.start()
    return _scheduler_thread


def watchdog_loop():
    """看门狗：调度线程意外退出时自动拉起，避免自动查询无声无息地停掉。"""
    while True:
        time.sleep(60)
        thread = _scheduler_thread
        if thread is None or not thread.is_alive():
            log("检测到调度线程已退出，正在自动重启")
            try:
                start_scheduler(first_run=False)
            except Exception as exc:
                log(f"重启调度线程失败：{exc}")


# ---------------------------------------------------------------- HTTP 服务

class Handler(SimpleHTTPRequestHandler):
    def __init__(self, *args, **kwargs):
        super().__init__(*args, directory=PUBLIC_DIR, **kwargs)

    # --- 响应助手 ---
    def _send_json(self, payload, status=200):
        body = json.dumps(payload, ensure_ascii=False).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        self.wfile.write(body)

    def _read_json(self):
        try:
            length = int(self.headers.get("Content-Length") or 0)
        except (TypeError, ValueError):
            length = 0
        if length <= 0:
            return {}
        try:
            return json.loads(self.rfile.read(length).decode("utf-8", "ignore")) or {}
        except Exception:
            return {}

    def _config_payload(self):
        cfg = load_config()
        token = (cfg.get("pushplus_token") or "").strip()
        secret = (cfg.get("wecom_secret") or "").strip()
        bot_key = parse_bot_key(cfg.get("wecom_bot_webhook"))
        return {
            "channel": cfg.get("channel") or "wecom_bot",
            "ready": channel_ready(cfg),
            "pushEnabled": bool(cfg.get("push_enabled")),
            "pushTimes": cfg.get("push_times") or [],
            "lastPush": cfg.get("last_push"),
            "nextPush": _next_push_at.strftime("%Y-%m-%d %H:%M:%S") if _next_push_at else None,
            "wecomBot": {
                "hasWebhook": bool(bot_key),
                "webhookMasked": mask_token(bot_key),
            },
            "wecom": {
                "corpid": cfg.get("wecom_corpid") or "",
                "agentid": cfg.get("wecom_agentid") or "",
                "touser": cfg.get("wecom_touser") or "@all",
                "hasSecret": bool(secret),
                "secretMasked": mask_token(secret),
            },
            "pushplus": {
                "hasToken": bool(token),
                "tokenMasked": mask_token(token),
            },
        }

    def _state_payload(self):
        records = load_records()
        latest = records[-1] if records else None
        prev = records[-2] if len(records) >= 2 else None
        cfg = load_config()
        return {
            "unit": "元/克",
            "source": "金投网 · 现货黄金",
            "latest": latest,
            "prev": prev,
            "records": records,
            "count": len(records),
            "monitorEnabled": bool(cfg.get("monitor_enabled", True)),
            "nextRun": _next_run_at.strftime("%Y-%m-%d %H:%M:%S") if _next_run_at else None,
            "schedulerAlive": bool(_scheduler_thread and _scheduler_thread.is_alive()),
            "lastTick": datetime.fromtimestamp(_last_tick).strftime("%Y-%m-%d %H:%M:%S") if _last_tick else None,
            "serverTime": now_text(),
            "push": self._config_payload(),
        }

    # --- 路由 ---
    def do_GET(self):
        path = urlparse(self.path).path
        if path == "/api/state":
            self._send_json(self._state_payload())
            return
        if path == "/api/config":
            self._send_json(self._config_payload())
            return
        if path == "/api/egress-ip":
            info = fetch_egress_ip() or {}
            self._send_json({
                "ok": bool(info.get("ip")),
                "ip": info.get("ip", ""),
                "location": info.get("location", ""),
                "isp": info.get("isp", ""),
            })
            return
        if path == "/":
            self.path = "/index.html"
        super().do_GET()

    def do_POST(self):
        path = urlparse(self.path).path

        if path == "/api/refresh":
            record, error = record_once("manual")
            payload = self._state_payload()
            payload["ok"] = error is None
            payload["error"] = error
            self._send_json(payload, 200 if error is None else 502)
            return

        if path == "/api/monitor":
            body = self._read_json()
            enabled = set_monitor(bool(body.get("enabled", True)))
            payload = self._state_payload()
            payload["ok"] = True
            self._send_json(payload)
            return

        if path == "/api/config":
            body = self._read_json()
            cfg = load_config()

            channel = body.get("channel")
            if channel in ("wecom", "wecom_bot", "pushplus"):
                cfg["channel"] = channel

            webhook = body.get("webhook")
            if isinstance(webhook, str) and webhook.strip():
                cfg["wecom_bot_webhook"] = webhook.strip()

            token = body.get("token")
            if isinstance(token, str) and token.strip():
                cfg["pushplus_token"] = token.strip()

            for field_in, field_cfg in (
                ("corpid", "wecom_corpid"),
                ("secret", "wecom_secret"),
                ("agentid", "wecom_agentid"),
                ("touser", "wecom_touser"),
            ):
                value = body.get(field_in)
                if isinstance(value, str) and value.strip():
                    cfg[field_cfg] = value.strip()

            if "pushEnabled" in body:
                cfg["push_enabled"] = bool(body.get("pushEnabled"))

            times = body.get("pushTimes")
            if isinstance(times, list):
                cleaned = []
                for item in times:
                    try:
                        hh, mm = str(item).strip().split(":")
                        hh, mm = int(hh), int(mm)
                        if 0 <= hh < 24 and 0 <= mm < 60:
                            cleaned.append(f"{hh:02d}:{mm:02d}")
                    except (ValueError, TypeError):
                        continue
                if cleaned:
                    cfg["push_times"] = sorted(set(cleaned))

            save_config(cfg)
            refresh_schedule()
            log(f"推送配置已更新：开启={cfg.get('push_enabled')} 时间={cfg.get('push_times')}")
            self._send_json({"ok": True, "config": self._config_payload()})
            return

        if path == "/api/push/clear":
            cfg = load_config()
            cfg["pushplus_token"] = ""
            cfg["wecom_secret"] = ""
            cfg["wecom_bot_webhook"] = ""
            save_config(cfg)
            refresh_schedule()
            log("已清除推送凭证")
            self._send_json({"ok": True, "config": self._config_payload()})
            return

        if path == "/api/push/test":
            ok, error = push_now()
            self._send_json({"ok": ok, "error": error, "config": self._config_payload()},
                            200 if ok else 502)
            return

        self._send_json({"ok": False, "error": "not found"}, 404)

    def log_message(self, fmt, *args):  # 静默访问日志
        pass


def port_listening(port):
    """端口上是否已有进程在监听（避免 Windows 的 SO_REUSEADDR 造成重复绑定）。"""
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.settimeout(0.25)
        return sock.connect_ex((HOST, port)) == 0


def make_server():
    """端口被占用时自动向后寻找可用端口。"""
    for port in range(PORT, PORT + 20):
        if port_listening(port):
            log(f"端口 {port} 已被占用，跳过")
            continue
        try:
            return ThreadingHTTPServer((HOST, port), Handler), port
        except OSError:
            continue
    raise RuntimeError(f"{PORT}-{PORT + 19} 端口均被占用，无法启动")


# ---------------------------------------------------------------- 入口

def main():
    if hasattr(sys.stdout, "reconfigure"):
        try:
            sys.stdout.reconfigure(encoding="utf-8")
        except Exception:
            pass

    os.makedirs(PUBLIC_DIR, exist_ok=True)
    os.makedirs(DATA_DIR, exist_ok=True)

    server, port = make_server()
    url = f"http://{HOST}:{port}"

    start_scheduler(first_run=True)
    threading.Thread(target=watchdog_loop, daemon=True, name="watchdog").start()
    if "--no-browser" not in sys.argv:
        threading.Thread(target=lambda: (time.sleep(1.2), webbrowser.open(url)), daemon=True).start()

    log("=" * 52)
    log("现货黄金实时金价监控已启动")
    log(f"页面地址：{url}")
    log("每小时整点自动查询一次；关闭本窗口即停止")
    log("=" * 52)

    try:
        server.serve_forever()
    except KeyboardInterrupt:
        log("已停止")
    finally:
        server.server_close()


if __name__ == "__main__":
    main()
