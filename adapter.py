import ctypes
import json
import os
import re
import ssl
import sys
import threading
import time
import urllib.error
import urllib.request
import winreg
from pathlib import Path

from wechatauto import WeChatDB
from wechatauto.db import Listener
from wechatauto.guia import WeChatGUI

try:
    from wechatauto.db import _get_zstd_module, _zstd_decompress
except Exception:  # older/newer wechatauto without these helpers
    _get_zstd_module = None
    _zstd_decompress = None


MUTEX_NAME = "Global\\WechatResonanceAdapter"
LOCAL_DIR = Path(__file__).resolve().parent / ".local"
JOURNAL_PATH = LOCAL_DIR / "delivered_commands.json"
ALLOWED_PATH = LOCAL_DIR / "allowed_chats.json"
JOURNAL_LIMIT = 2_000
ACK_DELAYS = (0.0, 0.5, 1.0, 2.0, 4.0, 8.0, 8.0)
RECEIPT_RETRY_SECONDS = 3.0

# Our own replies can come back through the listener (sender attribution in
# wechatauto 91dc0e1 is not reliable across DB shards). Anything we sent to the
# same chat with the same text inside this window is treated as an echo.
ECHO_WINDOW_SECONDS = 180
# Ignore rows older than this (watermark hiccups must not replay old chats).
STALE_SECONDS = 600
# Bridge accepts text up to 16000 chars.
MAX_TEXT = 15000

# Caddy/OpenSSL can occasionally close an otherwise complete HTTPS response
# without a TLS close_notify. Python 3.12 + OpenSSL 3 reports that as
# SSLEOFError by default. Ignore only that shutdown framing defect; certificate
# and hostname verification remain fully enabled.
HTTP_SSL_CONTEXT = ssl.create_default_context()
if hasattr(ssl, "OP_IGNORE_UNEXPECTED_EOF"):
    HTTP_SSL_CONTEXT.options |= ssl.OP_IGNORE_UNEXPECTED_EOF


def user_setting(name: str, default: str = "") -> str:
    value = os.environ.get(name)
    if value:
        return value
    try:
        with winreg.OpenKey(winreg.HKEY_CURRENT_USER, "Environment") as key:
            value, _ = winreg.QueryValueEx(key, name)
            return str(value)
    except OSError:
        return default


def required_setting(name: str) -> str:
    value = user_setting(name).strip()
    if not value:
        raise RuntimeError(f"{name} is not configured")
    return value


def int_setting(name: str, default: int) -> int:
    try:
        return int(user_setting(name, str(default)).strip() or default)
    except ValueError:
        return default


BRIDGE = required_setting("WECHAT_BRIDGE_URL").rstrip("/")
TOKEN = required_setting("WECHAT_AGENT_TOKEN")
# yuki's WeChat username (wxid_...). WECHAT_TARGET is the old name, still read.
YUKI = (user_setting("WECHAT_YUKI_ID") or user_setting("WECHAT_TARGET")).strip()
if not YUKI:
    raise RuntimeError("WECHAT_YUKI_ID is not configured")
# Extra names people may use to @ this account in groups (comma separated),
# e.g. a group nickname. The account nickname is always included.
SELF_ALIASES = [a.strip() for a in user_setting("WECHAT_SELF_ALIASES").split(",") if a.strip()]
GROUP_CONTEXT = max(0, int_setting("WECHAT_GROUP_CONTEXT", 30))
# Wakes per chat per 10 minutes for anyone except yuki's DM (API cost guard).
RATE_PER_10MIN = max(1, int_setting("WECHAT_RATE_PER_10MIN", 20))

SYSTEM_CHATS = {
    "filehelper", "weixin", "fmessage", "floatbottle", "medianote", "newsapp",
    "notifymessage", "brandsessionholder", "brandservicesessionholder",
    "qqmail", "qmessage", "tmessage", "mphelper", "exmail_tool",
    "opencustomerservicemsg", "@placeholder_foldgroup",
}
GROUP_PREFIX_RE = re.compile(r"^([A-Za-z0-9_\-.@]+):[ \t]*\r?\n?")

_mutex = ctypes.windll.kernel32.CreateMutexW(None, False, MUTEX_NAME)
if ctypes.windll.kernel32.GetLastError() == 183:
    print("[adapter] already running", flush=True)
    sys.exit(0)


def http_json(method: str, path: str, payload=None, timeout: int = 35):
    data = None
    headers = {
        "Authorization": f"Bearer {TOKEN}",
        "Accept": "application/json",
    }
    if payload is not None:
        data = json.dumps(payload, ensure_ascii=False).encode("utf-8")
        headers["Content-Type"] = "application/json"

    request = urllib.request.Request(
        BRIDGE + path,
        data=data,
        headers=headers,
        method=method,
    )
    with urllib.request.urlopen(request, timeout=timeout, context=HTTP_SSL_CONTEXT) as response:
        raw = response.read().decode("utf-8")
        return json.loads(raw) if raw else {}


def retry_json(method: str, path: str, payload=None, timeout: int = 12, attempts: int = 5):
    last_error = None
    for attempt in range(attempts):
        if attempt:
            time.sleep(min(0.5 * (2 ** (attempt - 1)), 4.0))
        try:
            return http_json(method, path, payload, timeout)
        except (urllib.error.URLError, TimeoutError, OSError) as exc:
            last_error = exc
    if last_error:
        raise last_error
    raise RuntimeError("request_failed")


class DeliveryJournal:
    """Durable sent-command journal plus positive-ACK outbox."""

    def __init__(self, path: Path):
        self.path = path
        self._items: list[str] = []
        self._set: set[str] = set()
        self._pending: set[str] = set()
        self._lock = threading.RLock()
        self._load()

    def _load(self) -> None:
        try:
            raw = json.loads(self.path.read_text(encoding="utf-8"))
            if isinstance(raw, list):
                items = [str(item) for item in raw if item]
                pending: list[str] = []
            elif isinstance(raw, dict):
                items = [str(item) for item in raw.get("delivered", []) if item]
                pending = [str(item) for item in raw.get("pendingReceipts", []) if item]
            else:
                items = []
                pending = []

            self._items = items[-JOURNAL_LIMIT:]
            self._set = set(self._items)
            self._pending = {item for item in pending if item in self._set}
        except (OSError, ValueError, TypeError):
            self._items = []
            self._set = set()
            self._pending = set()

    def _persist_locked(self) -> None:
        self.path.parent.mkdir(parents=True, exist_ok=True)
        temp = self.path.with_suffix(".tmp")
        temp.write_text(
            json.dumps(
                {
                    "delivered": self._items,
                    "pendingReceipts": sorted(self._pending),
                },
                ensure_ascii=False,
            ),
            encoding="utf-8",
        )
        temp.replace(self.path)

    def contains(self, command_id: str) -> bool:
        with self._lock:
            return command_id in self._set

    def remember(self, command_id: str) -> None:
        with self._lock:
            if command_id not in self._set:
                self._items.append(command_id)
                self._set.add(command_id)

            self._pending.add(command_id)
            if len(self._items) > JOURNAL_LIMIT:
                removed = self._items[:-JOURNAL_LIMIT]
                self._items = self._items[-JOURNAL_LIMIT:]
                live = set(self._items)
                for item in removed:
                    if item not in live:
                        self._set.discard(item)
                        self._pending.discard(item)

            self._persist_locked()

    def queue_receipt(self, command_id: str) -> None:
        with self._lock:
            if command_id not in self._set:
                return
            if command_id in self._pending:
                return
            self._pending.add(command_id)
            self._persist_locked()

    def mark_acknowledged(self, command_id: str) -> None:
        with self._lock:
            if command_id not in self._pending:
                return
            self._pending.discard(command_id)
            self._persist_locked()

    def pending_receipts(self) -> list[str]:
        with self._lock:
            return list(self._pending)


class AllowedChats:
    """Chats we may send to: yuki, plus any chat that woke us. Persisted."""

    def __init__(self, path: Path):
        self.path = path
        self._lock = threading.Lock()
        self._set: set[str] = {YUKI}
        try:
            raw = json.loads(path.read_text(encoding="utf-8"))
            if isinstance(raw, list):
                self._set.update(str(x) for x in raw if x)
        except (OSError, ValueError, TypeError):
            pass

    def add(self, chat: str) -> None:
        with self._lock:
            if chat in self._set:
                return
            self._set.add(chat)
            try:
                self.path.parent.mkdir(parents=True, exist_ok=True)
                temp = self.path.with_suffix(".tmp")
                temp.write_text(json.dumps(sorted(self._set), ensure_ascii=False), encoding="utf-8")
                temp.replace(self.path)
            except OSError as exc:
                print("[allowed:save-failed]", repr(exc), flush=True)

    def __contains__(self, chat: str) -> bool:
        with self._lock:
            return chat in self._set


class EchoGuard:
    def __init__(self):
        self._items: list[tuple[str, str, float]] = []
        self._lock = threading.Lock()

    def remember(self, chat: str, text: str) -> None:
        now = time.time()
        with self._lock:
            self._items = [i for i in self._items if now - i[2] < ECHO_WINDOW_SECONDS]
            self._items.append((chat, text.strip(), now))

    def is_echo(self, chat: str, text: str) -> bool:
        now = time.time()
        t = text.strip()
        with self._lock:
            return any(c == chat and x == t and now - ts < ECHO_WINDOW_SECONDS
                       for c, x, ts in self._items)


journal = DeliveryJournal(JOURNAL_PATH)
allowed = AllowedChats(ALLOWED_PATH)
echo = EchoGuard()
receipt_wake = threading.Event()


def acknowledge_once(command_id: str) -> bool:
    try:
        result = http_json(
            "POST",
            "/wechat/agent/result",
            {"commandId": command_id, "ok": True},
            timeout=8,
        )
        if result.get("ok"):
            print("[receipt:ack]", command_id, flush=True)
            return True
        print("[receipt:deferred]", command_id, repr(result), flush=True)
    except Exception as exc:
        print("[receipt:deferred]", command_id, repr(exc), flush=True)
    return False


def receipt_loop() -> None:
    print(
        "[receipt] outbox ready; pending=",
        len(journal.pending_receipts()),
        sep="",
        flush=True,
    )
    while True:
        pending = journal.pending_receipts()
        for command_id in pending:
            if acknowledge_once(command_id):
                journal.mark_acknowledged(command_id)

        receipt_wake.wait(RECEIPT_RETRY_SECONDS)
        receipt_wake.clear()


def queue_success_receipt(command_id: str) -> None:
    journal.queue_receipt(command_id)
    receipt_wake.set()


def acknowledge(command_id: str, ok: bool, error: str = "") -> bool:
    payload = {"commandId": command_id, "ok": ok}
    if error:
        payload["error"] = error[:1000]

    last_error = None
    for delay in ACK_DELAYS:
        if delay:
            time.sleep(delay)
        try:
            result = http_json("POST", "/wechat/agent/result", payload, timeout=12)
            if result.get("ok"):
                print("[ack]", command_id, "ok=" + str(ok), flush=True)
                return True
            last_error = RuntimeError(f"ack_rejected:{result!r}")
        except Exception as exc:
            last_error = exc
            print("[ack:retry]", command_id, repr(exc), flush=True)

    print("[ack:failed]", command_id, repr(last_error), flush=True)
    return False


def is_group(chat: str) -> bool:
    return chat.endswith("@chatroom")


def is_dm(chat: str) -> bool:
    return (
        bool(chat)
        and "@" not in chat
        and chat not in SYSTEM_CHATS
        and not chat.startswith("gh_")
    )


def clean(text: str) -> str:
    # The adapter's own header lines use these brackets; bodies may not.
    return str(text).replace("\u27e6", "[").replace("\u27e7", "]").strip()


def split_group_text(text: str) -> tuple[str, str]:
    """Group text rows look like 'wxid_xxx:\\nbody'. Own messages have no prefix."""
    m = GROUP_PREFIX_RE.match(text or "")
    if m:
        return m.group(1), text[m.end():].strip()
    return "", (text or "").strip()


def decode_source(src) -> str:
    if isinstance(src, str):
        return src
    if not isinstance(src, (bytes, bytearray)) or not src:
        return ""
    try:
        return bytes(src).decode("utf-8")
    except UnicodeDecodeError:
        pass
    if _get_zstd_module and _zstd_decompress:
        zstd = _get_zstd_module()
        if zstd:
            return _zstd_decompress(zstd, bytes(src)) or ""
    return ""


def main() -> None:
    db = WeChatDB()
    self_info = db.get_self_info()
    self_wxid = str(self_info.get("username") or db.wxid)
    self_names = [n for n in [str(self_info.get("nick_name") or "")] + SELF_ALIASES if n]
    yuki_name = db.get_nickname(YUKI) or YUKI

    print("[adapter] bridge:", BRIDGE, flush=True)
    print("[adapter] self:", self_info.get("nick_name"), self_wxid, "aliases:", self_names, flush=True)
    print("[adapter] yuki:", yuki_name, YUKI, flush=True)
    print("[adapter] mode: all DMs + groups when @-mentioned; group context", GROUP_CONTEXT, flush=True)
    print(
        "[adapter] delivery journal:",
        len(journal._items),
        "delivered;",
        len(journal.pending_receipts()),
        "receipt(s) pending",
        flush=True,
    )

    rate_lock = threading.Lock()
    rate_hits: dict[str, list[float]] = {}

    def over_rate(chat: str) -> bool:
        if chat == YUKI:
            return False
        now = time.time()
        with rate_lock:
            hits = [t for t in rate_hits.get(chat, []) if now - t < 600]
            if len(hits) >= RATE_PER_10MIN:
                rate_hits[chat] = hits
                return True
            hits.append(now)
            rate_hits[chat] = hits
            return False

    def mentioned_me(chat: str, msg: dict, body: str) -> bool:
        try:
            row = db.get_message_row(chat, int(msg.get("local_id") or 0))
        except Exception:
            row = None
        if row and row.get("sort_seq") == msg.get("sort_seq"):
            src = decode_source(row.get("source"))
            m = re.search(r"<atuserlist>(?:<!\[CDATA\[)?(.*?)(?:\]\]>)?</atuserlist>", src, re.S)
            if m and self_wxid in [x.strip() for x in m.group(1).split(",")]:
                return True
        return any(("@" + name) in body for name in self_names)

    def group_context(chat: str, current_seq, nicks: dict) -> str:
        if GROUP_CONTEXT <= 0:
            return ""
        try:
            rows = db.get_messages(chat, limit=GROUP_CONTEXT + 1)
        except Exception as exc:
            print("[context:error]", chat, repr(exc), flush=True)
            return ""
        lines = []
        for r in reversed(rows):
            if r.get("sort_seq") == current_seq:
                continue
            content = r.get("content")
            content = content if isinstance(content, str) else ""
            sender, body = split_group_text(content)
            if r.get("type") != "\u6587\u672c":
                body = "[%s]" % r.get("type")
            if not sender or sender == self_wxid:
                name = "\u6211\uff08Claude^\uff09"
            else:
                name = nicks.get(sender, sender)
            stamp = time.strftime("%H:%M", time.localtime(r.get("create_time") or 0))
            lines.append("%s %s: %s" % (stamp, clean(name), clean(body)[:200]))
        return "\n".join(lines[-GROUP_CONTEXT:])

    def who(is_yuki: bool) -> str:
        return "yuki \u672c\u4eba" if is_yuki else "\u4e0d\u662f yuki"

    def on_message(msg, listener) -> None:
        chat = str(msg.get("username") or "")
        if msg.get("type") != "\u6587\u672c":
            return
        content = msg.get("content")
        if not isinstance(content, str) or not content.strip():
            return
        created = int(msg.get("create_time") or 0)
        if created and time.time() - created > STALE_SECONDS:
            return

        if is_group(chat):
            sender, body = split_group_text(content)
            if not sender or sender == self_wxid or not body:
                return
            if not mentioned_me(chat, msg, body):
                return
            nicks = db.nickname_map(refresh=True)
            group_name = db.get_nickname(chat) or chat
            sender_name = nicks.get(sender, sender)
            is_yuki = sender == YUKI
            ctx = group_context(chat, msg.get("sort_seq"), nicks)
            head = "\u27e6\u5fae\u4fe1\u7fa4\u300c%s\u300d\uff5c%s @\u4e86\u6211\uff08%s\uff09\u27e7" % (
                clean(group_name), clean(sender_name), who(is_yuki))
            parts = [head]
            if ctx:
                parts += ["\u27e6\u7fa4\u91cc\u524d\u9762\u7684\u6d88\u606f\u27e7", ctx]
            parts += ["\u27e6\u4ed6\u8fd9\u6761\u27e7", clean(body)]
            text = "\n".join(parts)
            if len(text) > MAX_TEXT:
                overflow = len(text) - MAX_TEXT
                ctx = ctx[overflow + 20:]
                text = "\n".join([head, "\u27e6\u7fa4\u91cc\u524d\u9762\u7684\u6d88\u606f\u27e7", ctx,
                                  "\u27e6\u4ed6\u8fd9\u6761\u27e7", clean(body)])[:MAX_TEXT]
        elif is_dm(chat):
            body = content.strip()
            if str(msg.get("sender_username") or "") == self_wxid:
                return
            if echo.is_echo(chat, body):
                return
            is_yuki = chat == YUKI
            sender_name = db.get_nickname(chat) or chat
            text = "\u27e6\u5fae\u4fe1\u79c1\u4fe1\uff5c%s\uff08%s\uff09\u27e7\n%s" % (
                clean(sender_name), who(is_yuki), clean(body))[:MAX_TEXT]
        else:
            return

        if over_rate(chat):
            print("[inbound:rate-limited]", chat, flush=True)
            return

        allowed.add(chat)
        event_id = "wechat:{}:{}:{}".format(chat, created, msg.get("local_id") or 0)
        payload = {"eventId": event_id, "conversationId": chat, "text": text}
        try:
            result = retry_json("POST", "/wechat/agent/events", payload, timeout=12, attempts=5)
            print("[inbound]", event_id, "created=" + str(result.get("created")), flush=True)
        except Exception as exc:
            print("[inbound:error]", event_id, repr(exc), flush=True)

    def outbound_loop() -> None:
        gui = WeChatGUI()
        print("[outbound] sender ready", flush=True)

        while True:
            try:
                packet = http_json("GET", "/wechat/agent/next", timeout=35)
                command = packet.get("command")
                if not command:
                    continue

                command_id = str(command.get("id") or "")
                conversation_id = str(command.get("conversationId") or "")
                text = str(command.get("text") or "")

                if conversation_id not in allowed:
                    print("[outbound:reject]", conversation_id, flush=True)
                    acknowledge(command_id, False, "conversation_not_whitelisted")
                    continue

                if journal.contains(command_id):
                    print("[outbound:dedupe]", command_id, flush=True)
                    queue_success_receipt(command_id)
                    continue

                display_name = db.get_nickname(conversation_id) or conversation_id
                print("[outbound]", command_id, "to=" + display_name, flush=True)

                echo.remember(conversation_id, text)
                before_rows = db.get_messages(conversation_id, limit=1)
                before_sort_seq = int(before_rows[0].get("sort_seq") or 0) if before_rows else 0
                response = gui.send_msg(text, display_name, verify=True)

                if not response:
                    error_text = (
                        str(response.get("message") or "")
                        if isinstance(response, dict)
                        else ""
                    )
                    if "\u6570\u636e\u5e93\u672a\u786e\u8ba4" in error_text:
                        time.sleep(2)
                        recent = db.get_messages(conversation_id, limit=12)
                        confirmed = any(
                            int(row.get("sort_seq") or 0) > before_sort_seq
                            and int(row.get("sender_id") or 0) == 2
                            and str(row.get("content") or "") == text
                            for row in recent
                        )
                        if confirmed:
                            response = {"status": "success", "message": "confirmed_after_wait"}
                            print("[outbound:late-confirm]", command_id, flush=True)
                        else:
                            print("[outbound:retry-fresh-gui]", command_id, flush=True)
                            gui = WeChatGUI()
                            response = gui.send_msg(text, display_name, verify=True)

                if response:
                    journal.remember(command_id)
                    print("[outbound:sent]", command_id, flush=True)
                    receipt_wake.set()
                else:
                    error = (
                        str(response.get("message") or "send_failed")
                        if isinstance(response, dict)
                        else "send_failed"
                    )
                    print("[outbound:failed]", command_id, error, flush=True)
                    acknowledge(command_id, False, error)

            except urllib.error.HTTPError as exc:
                print("[outbound:http]", exc.code, flush=True)
                time.sleep(2)
            except Exception as exc:
                print("[outbound:error]", repr(exc), flush=True)
                time.sleep(2)

    listener = Listener(db, interval=0.8)
    listener.add_all(on_message, discover=True)
    listener.start()
    print("[listener] active for all chats", flush=True)

    receipt_worker = threading.Thread(
        target=receipt_loop,
        name="wechat-receipts",
        daemon=True,
    )
    receipt_worker.start()

    worker = threading.Thread(
        target=outbound_loop,
        name="wechat-outbound",
        daemon=True,
    )
    worker.start()

    try:
        heartbeat = retry_json("POST", "/wechat/agent/heartbeat", {}, timeout=12, attempts=3)
        print("[heartbeat]", heartbeat.get("ok"), flush=True)
    except Exception as exc:
        print("[heartbeat:error]", repr(exc), flush=True)

    try:
        while True:
            time.sleep(1)
    except KeyboardInterrupt:
        listener.stop()
        print("[adapter] stopped", flush=True)


if __name__ == "__main__":
    main()
