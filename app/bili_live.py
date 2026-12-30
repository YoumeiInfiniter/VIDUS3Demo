"""Bilibili Open Live subscriber. No publishing, cookie login or persistent chat log."""

import hashlib
import hmac
import json
import os
import secrets
import struct
import threading
import time
import urllib.request
import uuid
import zlib
from collections import Counter, OrderedDict
from urllib.parse import urlparse

import websocket

ENV = ("BILI_APP_ID", "BILI_ACCESS_KEY_ID", "BILI_ACCESS_KEY_SECRET", "BILI_ANCHOR_CODE")
BASE = "https://live-open.biliapi.com/v2/app/"
HEADER = struct.Struct(">IHHII")
MAX = 2**20
PREFIX = "LIVE_OPEN_PLATFORM_"


class PlatformError(Exception):
    pass


def headers(body, key, secret):
    fields = {
        "x-bili-accesskeyid": key,
        "x-bili-content-md5": hashlib.md5(body, usedforsecurity=False).hexdigest(),
        "x-bili-signature-method": "HMAC-SHA256",
        "x-bili-signature-nonce": str(uuid.uuid4()),
        "x-bili-signature-version": "1.0",
        "x-bili-timestamp": str(int(time.time())),
    }
    text = "\n".join(f"{k}:{v}" for k, v in sorted(fields.items()))
    return {
        **fields,
        "Authorization": hmac.new(secret.encode(), text.encode(), "sha256").hexdigest(),
        "Content-Type": "application/json",
        "Accept": "application/json",
    }


class NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, *args):
        return None


def post(endpoint, payload):
    body = json.dumps(payload, separators=(",", ":")).encode()
    request = urllib.request.Request(
        BASE + endpoint, data=body, headers=headers(body, os.environ[ENV[1]], os.environ[ENV[2]])
    )
    with urllib.request.build_opener(NoRedirect()).open(request, timeout=5) as response:
        result = json.loads(response.read(MAX))
    if result.get("code") != 0:
        code = result.get("code")
        raise PlatformError(f"平台返回错误 {code}" if type(code) is int else "平台请求未确认")
    return result.get("data") or {}


def packet(op, payload=b""):
    return HEADER.pack(16 + len(payload), 16, 1, op, 1) + payload


def unpack(data, nested=False):
    if not isinstance(data, bytes) or not 0 < len(data) <= MAX:
        raise ValueError("invalid packet")
    pos = 0
    while pos < len(data):
        if len(data) - pos < HEADER.size:
            raise ValueError("short header")
        size, head, ver, op, _ = HEADER.unpack_from(data, pos)
        if not 16 <= head <= size <= len(data) - pos:
            raise ValueError("invalid packet length")
        payload = data[pos + head : pos + size]
        pos += size
        if ver == 2 and not nested:
            decoder = zlib.decompressobj()
            raw = decoder.decompress(payload, MAX + 1)
            if not decoder.eof or decoder.unused_data or len(raw) > MAX:
                raise ValueError("bad compression")
            yield from unpack(raw, True)
        elif ver in (0, 1):
            yield op, payload
        else:
            raise PlatformError("未支持的长连协议版本")


def positive(n):
    return n if type(n) is int and 0 < n < 2**53 else 0


class Inbox:
    """Per connection. User handles are ephemeral and never use display names."""

    def __init__(self, room):
        self.room = str(room)
        self.salt = secrets.token_bytes(16)
        self.seen = OrderedDict()
        self.items = OrderedDict()
        self.counts = Counter()
        self.deleted = set()

    def expire(self, now):
        for key, (deadline, _, _) in list(self.items.items()):
            if deadline <= now:
                del self.items[key]
                self.counts["expired"] += 1

    def accept(self, event, now):
        data = event.get("data")
        if not isinstance(data, dict) or str(data.get("room_id")) != self.room:
            return
        cmd = event.get("cmd")
        if cmd == PREFIX + "SUPER_CHAT_DEL":
            ids = data.get("message_ids")
            if not isinstance(ids, list):
                return
            for n in ids[:100]:
                self.deleted.add(str(n))
            if len(self.deleted) > 4096:
                raise PlatformError("撤回记录已满，请重连")
            for key, (_, _, sc) in list(self.items.items()):
                if sc and sc in self.deleted:
                    del self.items[key]
            return
        kind = {
            PREFIX + "DM": "dm",
            PREFIX + "SUPER_CHAT": "sc",
            PREFIX + "SEND_GIFT": "gift",
            PREFIX + "LIKE": "like",
            PREFIX + "LIVE_ROOM_ENTER": "enter",
        }.get(cmd)
        if not kind:
            return
        mid = data.get("msg_id")
        if not isinstance(mid, str) or not 0 < len(mid) <= 160:
            return
        if mid in self.seen:
            self.counts["duplicate"] += 1
            return
        self.seen[mid] = True
        if len(self.seen) > 4096:
            self.seen.popitem(last=False)
        ts = positive(data.get("timestamp"))
        if ts and (ts > now + 30 or now - ts > 30):
            self.counts["expired"] += 1
            return
        self.counts[kind] += 1
        if kind not in ("dm", "sc") or (kind == "dm" and data.get("dm_type", 0) != 0):
            return
        paid = kind == "sc"
        text = data.get("message" if paid else "msg")
        sc = str(data.get("message_id") or "") if paid else ""
        if (
            not isinstance(text, str)
            or not text.strip()
            or (paid and (not sc or sc in self.deleted))
        ):
            return
        deadline = min(
            now + 30, (ts or now) + 30, (positive(data.get("end_time")) if paid else 0) or now + 30
        )
        uid = data.get("open_id") or data.get("uid") or uuid.uuid4().hex
        tag = hmac.new(self.salt, str(uid).encode(), "sha256").hexdigest()[:24]
        item = dict(
            speaker=str(data.get("uname") or "观众")[:32],
            text=" ".join(text.split())[:200],
            viewer_id="bili-" + tag,
            kind="paid" if paid else "normal",
            amount=positive(data.get("rmb")) if paid else 0,
        )
        self.expire(now)
        if len(self.items) >= 40:
            old = next((k for k, (_, v, _) in self.items.items() if v["kind"] == "normal"), None)
            self.counts["overflow"] += 1
            if not old and not paid:
                return
            self.items.pop(old or next(iter(self.items)))
        self.items[uuid.uuid4().hex] = (deadline, item, sc)


def replay():
    # Synthetic official-format fixtures, time relative to the operator's click.
    for i, (sec, user, kind, message) in enumerate(
        [
            (0, "阿左", "DM", "主播，明早六点的高铁，我妈非要塞我三袋橘子"),
            (2, "桃子", "LIVE_ROOM_ENTER", ""),
            (3, "米粒", "DM", "行李箱能合上吗哈哈"),
            (5, "阿左", "DM", "她说路上吃，车程一共四十分钟"),
            (6, "桃子", "LIKE", ""),
            (7, "米粒", "SEND_GIFT", ""),
            (9, "桃子", "SUPER_CHAT", "给明天第一次独自出远门的阿左送句祝福吧"),
            (12, "阿左", "DM", "我刚问了，原来有两袋是给室友的"),
        ]
    ):
        data = dict(room_id=10001, uname=user, open_id=user, msg_id=f"example-{i}", msg=message)
        if kind == "SUPER_CHAT":
            data.update(message=message, message_id=17, rmb=30)
        yield sec, dict(cmd=PREFIX + kind, data=data)


class Bridge:
    def __init__(self):
        self.lock = threading.Lock()
        self.thread = None
        self.owner = None
        self.box = None
        self.status = "未连接"
        self.mode = ""
        self.last = 0.0
        self.cancel = threading.Event()

    def handle(self, body):
        owner = body.get("client")
        action = body.get("action")
        if not isinstance(owner, str) or not 8 <= len(owner) <= 100:
            return {"ok": False, "error": "缺少控制页标识"}
        with self.lock:
            now = time.monotonic()
            active = self.thread and self.thread.is_alive()
            if self.mode == "demo" and now - self.last > 15:
                self.mode = ""
                self.status = "离线样本已超时"
                self.box = None
            if (active or self.mode) and self.owner != owner:
                return {"ok": False, "error": "另一控制页正在接收，请先在原页断开"}
            missing = [k for k in ENV if not os.environ.get(k, "").strip()]
            if action not in ("demo", "connect", "stop", "poll", "pick"):
                return {"ok": False, "error": "无效操作"}
            if action in ("demo", "connect"):
                if active or self.mode:
                    return {"ok": False, "error": "请先断开当前来源"}
                if action == "connect" and (missing or not os.environ[ENV[0]].isdigit()):
                    return {"ok": False, "error": "缺少或无效的服务端配置", "missing": missing}
                self.owner, self.last = owner, now
                self.cancel = threading.Event()
                self.mode = action
                if action == "demo":
                    self.box = Inbox(10001)
                    self.status = "离线样本"
                    self.schedule = list(replay())
                    self.start = now
                else:
                    self.status = "连接中"
                    self.thread = threading.Thread(target=self.run, daemon=True)
                    self.thread.start()
            if action == "stop":
                self.cancel.set()
                self.box = None
                self.mode = ""
                self.status = "断开中" if active else "已断开"
            self.last = now
            if self.mode == "demo":
                while self.schedule and now - self.start >= self.schedule[0][0]:
                    sec, event = self.schedule.pop(0)
                    self.box.accept(event, time.time() - (now - self.start - sec))
            box = self.box
            if box:
                box.expire(time.time())
            if action == "pick":
                key = body.get("key")
                if not box or not isinstance(key, str) or key not in box.items:
                    return {"ok": False, "error": "候选已过期、撤回或处理"}
                _, item, _ = box.items.pop(key)
                return {"ok": True, "item": item, "mode": self.mode}
            return dict(
                ok=True,
                status=self.status,
                mode=self.mode,
                missing=missing,
                closing=bool(active and not self.mode),
                finished=self.mode == "demo" and not self.schedule and not box.items,
                room=box.room if box else "",
                counts=dict(box.counts) if box else {},
                items=[dict(key=k, **v) for k, (_, v, _) in box.items.items()] if box else [],
            )

    def stopped(self):
        return self.cancel.is_set() or time.monotonic() - self.last > 15

    def run(self):
        game = None
        message = "已断开"
        try:
            app = int(os.environ[ENV[0]])
            data = post("start", {"app_id": app, "code": os.environ[ENV[3]]})
            game = data["game_info"]["game_id"]
            room = data["anchor_info"]["room_id"]
            ws = data["websocket_info"]
            if not game or not room:
                raise PlatformError("平台未返回有效房间")
            links = [u for u in ws["wss_link"] if urlparse(u).scheme == "wss"]
            if not links:
                raise PlatformError("未取得安全长连地址")
            heartbeat = time.monotonic() + 20
            for url in links[:3]:
                if self.stopped():
                    break
                sock = None
                ready = False
                try:
                    sock = websocket.create_connection(url, timeout=4, redirect_limit=0)
                    sock.settimeout(1)
                    sock.send_binary(packet(7, ws["auth_body"].encode()))
                    last_ack = time.monotonic()
                    ping = last_ack + 15
                    while not self.stopped():
                        now = time.monotonic()
                        if now >= heartbeat:
                            post("heartbeat", {"game_id": game})
                            heartbeat = now + 20
                        if now - last_ack > (35 if ready else 8):
                            raise TimeoutError()
                        if ready and now >= ping:
                            sock.send_binary(packet(2))
                            ping = now + 15
                        try:
                            raw = sock.recv()
                        except websocket.WebSocketTimeoutException:
                            continue
                        if not raw:
                            raise ConnectionError()
                        for op, payload in unpack(raw):
                            if op == 8:
                                if json.loads(payload).get("code") != 0:
                                    raise PlatformError("长连认证未通过")
                                with self.lock:
                                    if self.stopped():
                                        return
                                    self.box = Inbox(room)
                                    self.status = "已连接 · 人工选读"
                                ready = True
                            elif op == 3:
                                last_ack = time.monotonic()
                            elif op == 5 and ready:
                                event = json.loads(payload)
                                d = event.get("data") or {}
                                if (
                                    event.get("cmd") == PREFIX + "INTERACTION_END"
                                    and d.get("game_id") == game
                                ) or (
                                    event.get("cmd") == PREFIX + "LIVE_END"
                                    and str(d.get("room_id")) == str(room)
                                ):
                                    return
                                with self.lock:
                                    if self.box:
                                        self.box.accept(event, time.time())
                    return
                except (OSError, websocket.WebSocketException):
                    with self.lock:
                        self.box = None
                        self.status = "长连中断"
                    if ready:
                        raise
                finally:
                    if sock:
                        sock.close(timeout=1)
            if not self.stopped():
                message = "长连未建立，请检查网络"
        except PlatformError as e:
            message = str(e)
        except Exception:
            message = "连接异常，已停止接收"
        finally:
            with self.lock:
                self.box = None
                self.mode = ""
                self.status = "正在结束互动"
            if game:
                try:
                    post("end", {"app_id": app, "game_id": game})
                except Exception:
                    message = "互动结束未确认，请在平台核查"
            with self.lock:
                self.status = message

    def close(self):
        self.cancel.set()
        if self.thread:
            self.thread.join(13)
