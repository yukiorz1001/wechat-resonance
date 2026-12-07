"""QQ official bot <-> resonance Bridge adapter.

Private chat (C2C) and group messages. Receives events over the QQ WebSocket
gateway, forwards them to the Bridge (/wechat/agent/* endpoints, which are
platform-agnostic), and sends the Bridge's reply commands back as QQ passive
replies.

Conversation ids sent to the Bridge:
  <user_openid>            private chat
  group_<group_openid>     group chat

Group messages that @ the bot (GROUP_AT_MESSAGE_CREATE) wake the bot. When the
group lets the bot see all messages, the rest (GROUP_MESSAGE_CREATE) are only
kept in the Bridge's group history (/wechat/agent/observe): no wake, no reply.
In that mode QQ may deliver an @-the-bot message as GROUP_MESSAGE_CREATE; such
messages are detected (mentions list or the bot id in the raw content) and
wake the bot like GROUP_AT_MESSAGE_CREATE.

Settings (environment variable or HKCU\\Environment on Windows):
  QQ_APP_ID        bot AppID
  QQ_APP_SECRET    bot AppSecret (never commit this)
  QQ_BRIDGE_URL    Bridge base URL for the QQ instance
  QQ_AGENT_TOKEN   Bridge agent token
  QQ_YUKI_OPENID   optional; yuki's user_openid for this bot (printed on first message)
  QQ_CONTACTS      optional; name list keyed by the last 6 chars of an openid,
                   e.g. "A12354=ty;123ABC=someone". Shown in message headers.
                   Keep it in the server settings, not in the repo.
  QQ_SANDBOX       optional; 1 = use sandbox API base
"""
import asyncio
import json
import os
import ssl
import sys
import threading
import time
import urllib.error
import urllib.request
from collections import deque
from pathlib import Path

import websockets

try:
    import winreg
except ImportError:  # not Windows
    winreg = None


def user_setting(name: str, default: str = "") -> str:
    value = os.environ.get(name)
    if value:
        return value
    if winreg is not None:
        try:
            with winreg.OpenKey(winreg.HKEY_CURRENT_USER, "Environment") as key:
                value, _ = winreg.QueryValueEx(key, name)
                return str(value)
        except OSError:
            pass
    return default


def required_setting(name: str) -> str:
    value = user_setting(name).strip()
    if not value:
        raise RuntimeError(f"{name} is not configured")
    return value


def parse_contacts(raw: str) -> dict:
    """"A12354=ty;123ABC=someone" -> {"A12354": "ty", ...}. Bad parts are skipped."""
    out = {}
    for part in raw.replace("\n", ";").replace("\uff1b", ";").split(";"):
        key, sep, name = part.partition("=")
        key, name = key.strip().upper(), name.strip()
        if sep and key and name:
            out[key[-6:]] = name
    return out


APP_ID = required_setting("QQ_APP_ID")
APP_SECRET = required_setting("QQ_APP_SECRET")
BRIDGE = required_setting("QQ_BRIDGE_URL").rstrip("/")
AGENT_TOKEN = required_setting("QQ_AGENT_TOKEN")
YUKI = user_setting("QQ_YUKI_OPENID").strip()
CONTACTS = parse_contacts(user_setting("QQ_CONTACTS"))
SANDBOX = user_setting("QQ_SANDBOX", "0").strip().lower() in ("1", "true", "yes")

API = "https://sandbox.api.sgroup.qq.com" if SANDBOX else "https://api.sgroup.qq.com"
TOKEN_URL = "https://bots.qq.com/app/getAppAccessToken"
INTENTS = 1 << 25  # GROUP_AND_C2C_EVENT: C2C_MESSAGE_CREATE, FRIEND_ADD/DEL, GROUP_AT_MESSAGE_CREATE

GROUP_PREFIX = "group_"
MAX_TEXT = 15000            # Bridge accepts up to 16000 chars
MAX_OBSERVE = 1500          # Bridge keeps 300 chars per line anyway
REPLY_WINDOW_C2C = 55 * 60  # passive reply window per inbound msg_id (QQ: 60 min)
REPLY_WINDOW_GROUP = 4 * 60 + 30  # group passive window (QQ: 5 min)
MAX_PASSIVE = 4             # passive replies per inbound msg_id
RATE_PER_10MIN = 20         # wakes per sender per 10 min, except yuki
ACK_DELAYS = (0.0, 0.5, 1.0, 2.0, 4.0, 8.0)
# Cloudflare in front of the Bridge blocks the default "Python-urllib/x.y" agent with 403.
USER_AGENT = "chenyuan-qq-adapter/1.0"

LOCAL_DIR = Path(__file__).resolve().parent / ".local-qq"
JOURNAL_PATH = LOCAL_DIR / "delivered_commands.json"
ALLOWED_PATH = LOCAL_DIR / "allowed_openids.json"
JOURNAL_LIMIT = 2000

HTTP_SSL_CONTEXT = ssl.create_default_context()
if hasattr(ssl, "OP_IGNORE_UNEXPECTED_EOF"):
    HTTP_SSL_CONTEXT.options |= ssl.OP_IGNORE_UNEXPECTED_EOF

if sys.platform == "win32":
    import ctypes
    _mutex = ctypes.windll.kernel32.CreateMutexW(None, False, "Global\\QQResonanceAdapter")
    if ctypes.windll.kernel32.GetLastError() == 183:
        print("[qq] already running", flush=True)
        sys.exit(0)

# Filled from the gateway READY event; used to spot @-the-bot in plain group messages.
BOT = {"id": ""}


def log(*args) -> None:
    print(time.strftime("%H:%M:%S"), *args, flush=True)


def shape(d) -> str:
    """Field names of an event payload, never the values (no chat text in logs)."""
    if not isinstance(d, dict):
        return type(d).__name__
    parts = []
    for k in sorted(d):
        v = d[k]
        if isinstance(v, list):
            inner = shape(v[0]) if v and isinstance(v[0], dict) else ""
            parts.append(f"{k}[{len(v)}]" + (f"<{inner}>" if inner else ""))
        elif isinstance(v, dict):
            parts.append(f"{k}{{{','.join(sorted(v))}}}")
        else:
            parts.append(k)
    return " ".join(parts)


def request_json(method: str, url: str, payload=None, headers=None, timeout: int = 15):
    data = None
    h = {"Accept": "application/json", "User-Agent": USER_AGENT}
    h.update(headers or {})
    if payload is not None:
        data = json.dumps(payload, ensure_ascii=False).encode("utf-8")
        h["Content-Type"] = "application/json"
    req = urllib.request.Request(url, data=data, headers=h, method=method)
    with urllib.request.urlopen(req, timeout=timeout, context=HTTP_SSL_CONTEXT) as resp:
        raw = resp.read().decode("utf-8")
        return json.loads(raw) if raw else {}


def http_error_text(exc: urllib.error.HTTPError) -> str:
    try:
        body = exc.read().decode("utf-8", "replace")
    except Exception:
        body = ""
    return f"http_{exc.code}:{body[:500]}"


def bridge(method: str, path: str, payload=None, timeout: int = 12):
    return request_json(method, BRIDGE + path, payload,
                        {"Authorization": f"Bearer {AGENT_TOKEN}"}, timeout)


def bridge_retry(method: str, path: str, payload=None, timeout: int = 12, attempts: int = 5):
    last = None
    for i in range(attempts):
        if i:
            time.sleep(min(0.5 * (2 ** (i - 1)), 4.0))
        try:
            return bridge(method, path, payload, timeout)
        except (urllib.error.URLError, TimeoutError, OSError) as exc:
            last = exc
    raise last or RuntimeError("request_failed")


class AccessToken:
    def __init__(self):
        self._token = ""
        self._expires = 0.0
        self._lock = threading.Lock()

    def get(self) -> str:
        with self._lock:
            if self._token and time.time() < self._expires - 60:
                return self._token
            r = request_json("POST", TOKEN_URL, {"appId": APP_ID, "clientSecret": APP_SECRET})
            if not r.get("access_token"):
                raise RuntimeError(f"token_failed:{r!r}"[:300])
            self._token = r["access_token"]
            self._expires = time.time() + int(r.get("expires_in") or 7200)
            log("[token] refreshed, expires in", r.get("expires_in"))
            return self._token

    def header(self) -> dict:
        return {"Authorization": f"QQBot {self.get()}"}


class JsonSet:
    def __init__(self, path: Path, seed=(), limit: int = 0):
        self.path = path
        self.limit = limit
        self._lock = threading.Lock()
        self._items: list[str] = []
        try:
            raw = json.loads(path.read_text(encoding="utf-8"))
            if isinstance(raw, list):
                self._items = [str(x) for x in raw if x]
        except (OSError, ValueError, TypeError):
            pass
        for s in seed:
            if s and s not in self._items:
                self._items.append(s)
        self._set = set(self._items)

    def add(self, item: str) -> None:
        with self._lock:
            if item in self._set:
                return
            self._items.append(item)
            self._set.add(item)
            if self.limit and len(self._items) > self.limit:
                for old in self._items[:-self.limit]:
                    self._set.discard(old)
                self._items = self._items[-self.limit:]
            try:
                self.path.parent.mkdir(parents=True, exist_ok=True)
                tmp = self.path.with_suffix(".tmp")
                tmp.write_text(json.dumps(self._items, ensure_ascii=False), encoding="utf-8")
                tmp.replace(self.path)
            except OSError as exc:
                log("[save-failed]", self.path.name, repr(exc))

    def __contains__(self, item: str) -> bool:
        with self._lock:
            return item in self._set


class ReplyState:
    """Latest inbound msg_id per conversation, for passive replies."""

    def __init__(self):
        self._lock = threading.Lock()
        self._state: dict[str, dict] = {}

    def note(self, conv: str, msg_id: str, window: float) -> None:
        with self._lock:
            self._state[conv] = {"msg_id": msg_id, "at": time.time(), "used": 0, "window": window}

    def take(self, conv: str):
        with self._lock:
            s = self._state.get(conv)
            if not s or time.time() - s["at"] > s["window"] or s["used"] >= MAX_PASSIVE:
                return None, None
            s["used"] += 1
            return s["msg_id"], s["used"]


token = AccessToken()
journal = JsonSet(JOURNAL_PATH, limit=JOURNAL_LIMIT)
allowed = JsonSet(ALLOWED_PATH, seed=[YUKI] if YUKI else [])
replies = ReplyState()
seen_ids: deque = deque(maxlen=2000)
seen_lock = threading.Lock()
rate_hits: dict[str, list[float]] = {}
rate_lock = threading.Lock()


def clean(text: str) -> str:
    return str(text).replace("\u27e6", "[").replace("\u27e7", "]").strip()


def who_is(openid: str, fallback: str) -> str:
    if YUKI and openid == YUKI:
        return "yuki 本人"
    name = CONTACTS.get(openid[-6:].upper())
    if name:
        return f"{clean(name)}，不是 yuki"
    return fallback


def over_rate(sender: str) -> bool:
    if YUKI and sender == YUKI:
        return False
    now = time.time()
    with rate_lock:
        hits = [t for t in rate_hits.get(sender, []) if now - t < 600]
        limited = len(hits) >= RATE_PER_10MIN
        if not limited:
            hits.append(now)
        rate_hits[sender] = hits
        return limited


def first_seen(msg_id: str) -> bool:
    with seen_lock:
        if msg_id in seen_ids:
            return False
        seen_ids.append(msg_id)
        return True


def message_text(d: dict) -> str:
    content = clean(d.get("content") or "")
    attachments = d.get("attachments") or []
    if attachments:
        kinds = "、".join(str(a.get("content_type") or "附件") for a in attachments)
        content = (content + "\n" if content else "") + f"[发了：{kinds}]"
    return content


def forward(conv: str, msg_id: str, text: str) -> None:
    payload = {"eventId": f"qq:{msg_id}", "conversationId": conv, "text": text[:MAX_TEXT]}
    try:
        r = bridge_retry("POST", "/wechat/agent/events", payload)
        log("[inbound]", conv[-6:], "created=" + str(r.get("created")))
    except Exception as exc:
        log("[inbound:error]", repr(exc))


def observe(conv: str, text: str) -> None:
    """Keep-only: the Bridge stores it in group history, never wakes or replies."""
    payload = {"conversationId": conv, "text": text[:MAX_OBSERVE]}
    try:
        r = bridge_retry("POST", "/wechat/agent/observe", payload, attempts=2)
        log("[group:kept]", conv[-6:], "kept=" + str(r.get("kept")))
    except Exception as exc:
        log("[group:kept:error]", repr(exc))


def on_c2c(d: dict) -> None:
    msg_id = str(d.get("id") or "")
    openid = str((d.get("author") or {}).get("user_openid") or "")
    if not msg_id or not openid or not first_seen(msg_id):
        return
    content = message_text(d)
    if not content:
        return

    replies.note(openid, msg_id, REPLY_WINDOW_C2C)
    if not YUKI:
        log("[inbound] openid =", openid, "(if this is yuki, set QQ_YUKI_OPENID to it)")
    if over_rate(openid):
        log("[inbound:rate-limited]", openid[-6:])
        return
    allowed.add(openid)

    who = "身份未确认" if not YUKI else who_is(openid, "不是 yuki，名单里没有")
    forward(openid, msg_id, f"\u27e6QQ私聊｜{openid[-6:]}（{who}）\u27e7\n{content}")


def group_header(group: str, member: str) -> str:
    who = who_is(member, "群成员，名单里没有")
    return f"\u27e6QQ群聊｜群{group[-6:]}｜{member[-6:]}（{who}）\u27e7"


def on_group_at(d: dict) -> None:
    msg_id = str(d.get("id") or "")
    group = str(d.get("group_openid") or "")
    member = str((d.get("author") or {}).get("member_openid") or "")
    # Field names only, to find where the "recent 10 messages" setting puts its data.
    log("[group:shape]", shape(d))
    if not msg_id or not group or not member or not first_seen(msg_id):
        return
    content = message_text(d)
    if not content:
        return

    conv = GROUP_PREFIX + group
    replies.note(conv, msg_id, REPLY_WINDOW_GROUP)
    # Logged so we can compare a member's group id with their private-chat id.
    log("[group] group =", group[-6:], "member =", member,
        "user_openid =", str((d.get("author") or {}).get("user_openid") or "-"))
    if over_rate(member):
        log("[group:rate-limited]", member[-6:])
        return
    allowed.add(conv)

    forward(conv, msg_id, f"{group_header(group, member)}\n{content}")


def mentions_bot(d: dict) -> bool:
    """True when a plain group message @s this bot."""
    bot_id = BOT["id"]
    for m in d.get("mentions") or []:
        if not isinstance(m, dict):
            continue
        if m.get("is_you") or m.get("bot"):
            return True
        ids = (m.get("id"), m.get("member_openid"), m.get("user_openid"))
        if bot_id and any(str(x or "") == bot_id for x in ids):
            return True
    raw = str(d.get("content") or "")
    return bool(bot_id) and bot_id in raw


def probe_plain(d: dict, at: bool) -> None:
    """Types and flags only, never the chat text: to confirm how QQ marks an @."""
    raw = str(d.get("content") or "")
    scene = d.get("message_scene") or {}
    mentions = d.get("mentions") or []
    first = mentions[0] if mentions and isinstance(mentions[0], dict) else {}
    log("[group:plain]",
        "type=" + str(d.get("message_type")),
        "scene=" + str(scene.get("source") if isinstance(scene, dict) else "-"),
        "mentions=" + str(len(mentions)),
        "mention0=" + ",".join(f"{k}:{v}" for k, v in sorted(first.items())
                               if isinstance(v, bool)) if first else "mention0=-",
        "marker=" + str("<@" in raw or "<qqbot-at" in raw),
        "botid_in=" + str(bool(BOT["id"]) and BOT["id"] in raw),
        "at=" + str(at))
    if mentions or "<@" in raw or "<qqbot-at" in raw:
        log("[group:plain:shape]", shape(d))


def on_group_plain(d: dict) -> None:
    """A group message: wake if it @s the bot, otherwise keep only (no wake, no reply)."""
    at = mentions_bot(d)
    probe_plain(d, at)
    if at:
        on_group_at(d)
        return
    msg_id = str(d.get("id") or "")
    group = str(d.get("group_openid") or "")
    member = str((d.get("author") or {}).get("member_openid") or "")
    if not msg_id or not group or not member or not first_seen(msg_id):
        return
    content = message_text(d)
    if not content:
        return
    observe(GROUP_PREFIX + group, f"{group_header(group, member)} {content}")


def acknowledge(command_id: str, ok: bool, error: str = "") -> bool:
    payload = {"commandId": command_id, "ok": ok}
    if error:
        payload["error"] = error[:1000]
    for delay in ACK_DELAYS:
        if delay:
            time.sleep(delay)
        try:
            if bridge("POST", "/wechat/agent/result", payload).get("ok"):
                log("[ack]", command_id, "ok=" + str(ok))
                return True
        except Exception as exc:
            log("[ack:retry]", command_id, repr(exc))
    log("[ack:failed]", command_id)
    return False


def send(conv: str, text: str) -> None:
    body = {"content": text, "msg_type": 0}
    msg_id, msg_seq = replies.take(conv)
    if msg_id:
        body["msg_id"] = msg_id
        body["msg_seq"] = msg_seq
    else:
        log("[outbound] no passive window left; trying active message")
    if conv.startswith(GROUP_PREFIX):
        url = f"{API}/v2/groups/{conv[len(GROUP_PREFIX):]}/messages"
    else:
        url = f"{API}/v2/users/{conv}/messages"
    request_json("POST", url, body, token.header())


def outbound_loop() -> None:
    log("[outbound] ready")
    while True:
        try:
            packet = bridge("GET", "/wechat/agent/next", timeout=35)
            command = packet.get("command")
            if not command:
                continue
            cid = str(command.get("id") or "")
            conv = str(command.get("conversationId") or "")
            text = str(command.get("text") or "")
            if conv not in allowed:
                log("[outbound:reject]", conv[-6:])
                acknowledge(cid, False, "conversation_not_whitelisted")
                continue
            if cid in journal:
                log("[outbound:dedupe]", cid)
                acknowledge(cid, True)
                continue
            try:
                send(conv, text)
            except urllib.error.HTTPError as exc:
                err = http_error_text(exc)
                log("[outbound:failed]", cid, err)
                acknowledge(cid, False, err)
                continue
            journal.add(cid)
            log("[outbound:sent]", cid, "to", conv[-6:])
            acknowledge(cid, True)
        except urllib.error.HTTPError as exc:
            log("[outbound:bridge]", exc.code)
            time.sleep(2)
        except Exception as exc:
            log("[outbound:error]", repr(exc))
            time.sleep(2)


async def gateway() -> None:
    session_id = None
    seq = None
    while True:
        try:
            header = await asyncio.to_thread(token.header)
            gw = await asyncio.to_thread(request_json, "GET", API + "/gateway", None, header)
            async with websockets.connect(gw["url"], max_size=None) as ws:
                hello = json.loads(await ws.recv())
                interval = float(hello["d"]["heartbeat_interval"]) / 1000.0
                tok = await asyncio.to_thread(token.get)
                if session_id and seq is not None:
                    await ws.send(json.dumps({"op": 6, "d": {
                        "token": f"QQBot {tok}", "session_id": session_id, "seq": seq}}))
                else:
                    await ws.send(json.dumps({"op": 2, "d": {
                        "token": f"QQBot {tok}", "intents": INTENTS,
                        "shard": [0, 1], "properties": {}}}))

                async def beat():
                    while True:
                        await asyncio.sleep(interval)
                        await ws.send(json.dumps({"op": 1, "d": seq}))

                hb = asyncio.create_task(beat())
                try:
                    async for raw in ws:
                        p = json.loads(raw)
                        op = p.get("op")
                        if p.get("s") is not None:
                            seq = p["s"]
                        if op == 0:
                            t = p.get("t")
                            d = p.get("d") or {}
                            if t == "READY":
                                session_id = d.get("session_id")
                                user = d.get("user") or {}
                                BOT["id"] = str(user.get("id") or "")
                                log("[gateway] ready as", user.get("username"),
                                    "bot id ..." + BOT["id"][-4:] if BOT["id"] else "(no bot id)")
                            elif t == "RESUMED":
                                log("[gateway] resumed")
                            elif t == "C2C_MESSAGE_CREATE":
                                await asyncio.to_thread(on_c2c, d)
                            elif t == "GROUP_AT_MESSAGE_CREATE":
                                await asyncio.to_thread(on_group_at, d)
                            elif t == "GROUP_MESSAGE_CREATE":
                                await asyncio.to_thread(on_group_plain, d)
                            elif t in ("FRIEND_ADD", "FRIEND_DEL", "GROUP_ADD_ROBOT", "GROUP_DEL_ROBOT"):
                                log("[gateway]", t, str(d.get("openid") or d.get("group_openid") or "")[-6:])
                            else:
                                # Not handled yet; field names only, no values.
                                log("[gateway:unhandled]", t, shape(d))
                        elif op == 7:
                            log("[gateway] server asked to reconnect")
                            break
                        elif op == 9:
                            log("[gateway] invalid session; will identify again")
                            session_id, seq = None, None
                            break
                finally:
                    hb.cancel()
        except websockets.ConnectionClosed as exc:
            log("[gateway] closed", getattr(exc, "code", ""), getattr(exc, "reason", ""))
        except urllib.error.HTTPError as exc:
            log("[gateway] http", http_error_text(exc))
        except Exception as exc:
            log("[gateway] error", repr(exc))
        await asyncio.sleep(5)


def main() -> None:
    log("[qq] api:", API, "bridge:", BRIDGE)
    log("[qq] yuki openid:", YUKI[-6:] if YUKI else "(not set yet)")
    log("[qq] contacts:", len(CONTACTS))
    try:
        r = bridge_retry("POST", "/wechat/agent/heartbeat", {}, attempts=3)
        log("[heartbeat]", r.get("ok"))
    except Exception as exc:
        log("[heartbeat:error]", repr(exc))
    threading.Thread(target=outbound_loop, name="qq-outbound", daemon=True).start()
    try:
        asyncio.run(gateway())
    except KeyboardInterrupt:
        log("[qq] stopped")


if __name__ == "__main__":
    main()
