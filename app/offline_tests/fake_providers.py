"""离线验收用假供应商：Vidu HTTP/WS、LLM、TTS、ASR、RTC 全部本地替身，禁止真实外呼。"""
from __future__ import annotations

import json
import os
import socket
import tempfile
import threading
import time
import urllib.parse
import uuid
from pathlib import Path

import websocket


class FakeCreditError(AssertionError):
    pass

def ensure_isolated_env() -> str:
    """测试入口先隔离 HOME/凭证/录音目录，避免触碰真实缓存、token 或凭证文件。"""
    if os.environ.get("VIDU_OFFLINE_TEST") == "1" and os.environ.get("HOME"):
        return os.environ["HOME"]
    home = tempfile.mkdtemp(prefix="vidu-offline-home-")
    os.environ["HOME"] = home
    os.environ["CONSOLE_TOKEN_FILE"] = str(Path(home) / "console_token")
    os.environ["CONSOLE_VOICE_DIR"] = str(Path(home) / "voice")
    os.environ["VIDU_OFFLINE_TEST"] = "1"
    return home


def install_network_guard():
    """只允许本机 loopback / unix socket；任何第三方外呼在测试中直接失败。"""
    if getattr(socket.socket.connect, "_offline_test_guard", False):
        return
    real_connect = socket.socket.connect
    real_connect_ex = socket.socket.connect_ex
    real_getaddrinfo = socket.getaddrinfo

    def _is_local_host(host) -> bool:
        h = str(host or "").lower()
        return h in ("127.0.0.1", "localhost", "::1", "") or h.startswith("127.")

    def guarded_connect(self, address):
        try:
            host = address[0] if isinstance(address, tuple) and address else None
        except Exception:
            host = None
        if getattr(self, "family", None) == socket.AF_UNIX or host is None or _is_local_host(host):
            return real_connect(self, address)
        raise FakeCreditError(f"offline test blocked external socket connect to {address!r}")

    def guarded_connect_ex(self, address):
        try:
            host = address[0] if isinstance(address, tuple) and address else None
        except Exception:
            host = None
        if getattr(self, "family", None) == socket.AF_UNIX or host is None or _is_local_host(host):
            return real_connect_ex(self, address)
        raise FakeCreditError(f"offline test blocked external socket connect_ex to {address!r}")

    def guarded_getaddrinfo(host, port, *args, **kwargs):
        if _is_local_host(host):
            return real_getaddrinfo(host, port, *args, **kwargs)
        raise FakeCreditError(f"offline test blocked DNS lookup for {host!r}")

    socket.socket.connect = guarded_connect  # type: ignore[assignment]
    socket.socket.connect_ex = guarded_connect_ex  # type: ignore[assignment]
    socket.getaddrinfo = guarded_getaddrinfo  # type: ignore[assignment]
    socket.socket.connect._offline_test_guard = True  # type: ignore[attr-defined]


class FakeWS:
    def __init__(self, vidu: "FakeVidu", live_id: str, conn_id: str, client_secret: str, behavior: dict):
        self.vidu = vidu
        self.live_id = live_id
        self.conn_id = conn_id
        self.client_secret = client_secret
        self.behavior = dict(behavior or {})
        self.incoming: list = []
        self.cv = threading.Condition()
        self.closed = False
        self.timeout = 1.0
        self.recv_error: BaseException | None = None
        self.sent_frames: list[dict] = []
        self.sent_binary: list[bytes] = []
        self.send_error: BaseException | None = None
        self.ack_sent = False
        self.seq_seen: list[int] = []

    def settimeout(self, t):
        self.timeout = t

    def send(self, raw):
        if self.closed:
            raise ConnectionError("fake ws closed")
        if self.send_error:
            raise self.send_error
        try:
            msg = json.loads(raw) if isinstance(raw, str) else {}
        except Exception:
            msg = {}
        if not isinstance(msg, dict):
            msg = {}
        if "seq_id" in msg:
            self.seq_seen.append(msg.get("seq_id"))
        hook = self.vidu.on_ws_send_json
        if hook:
            hook(self, msg)
        if self.closed:
            raise ConnectionError("fake ws closed")
        self.sent_frames.append(msg)
        self.vidu.frames.append({"live_id": self.live_id, "conn_id": self.conn_id, "ws": self, "frame": msg})
        typ = msg.get("type")
        if typ == 1:
            # 行为可指定第几次连接 ack；由 vidu 的 ws_behavior 决定
            if self.behavior.get("ack_false"):
                ack = {
                    "type": 2, "live_id": self.live_id, "conn_id": self.conn_id, "seq_id": 2,
                    "payload": {"conn_init_ack": {"success": False}},
                }
                with self.cv:
                    self.incoming.append(json.dumps(ack, ensure_ascii=False))
                    self.ack_sent = True
                    self.cv.notify_all()
            elif bool(self.behavior.get("ack", True)):
                ack = {
                    "type": 2, "live_id": self.live_id, "conn_id": self.conn_id, "seq_id": 2,
                    "payload": {"conn_init_ack": {"success": True}},
                }
                with self.cv:
                    self.incoming.append(json.dumps(ack, ensure_ascii=False))
                    self.ack_sent = True
                    self.cv.notify_all()
            # ack missing：什么都不放，让 recv 超时直到 ACK 超时
        elif typ == 5:
            if self.behavior.get("hangup_works", True):
                self.vidu.mark_ended(self.live_id, close_reason=(msg.get("payload") or {}).get("hangup", {}).get("hangup_reason", "client_hangup"))
        elif typ == 7:
            self.vidu.interrupts.append({"live_id": self.live_id, "conn_id": self.conn_id, "ws": self, "frame": msg})
        elif typ in (9, 10):
            pass
        return None

    def send_binary(self, data):
        if self.closed:
            raise ConnectionError("fake ws closed")
        if self.send_error:
            raise self.send_error
        hook = self.vidu.on_ws_send_binary
        if hook:
            hook(self, data)
        if self.closed:
            raise ConnectionError("fake ws closed")
        self.sent_binary.append(bytes(data))
        self.vidu.binary_frames.append({"live_id": self.live_id, "conn_id": self.conn_id, "ws": self, "bytes": len(data)})
        return None

    def recv(self):
        hook = self.vidu.on_ws_recv
        if hook:
            hook(self)
        with self.cv:
            if self.recv_error is not None:
                err = self.recv_error
                self.recv_error = None
                raise err
            if self.incoming:
                return self.incoming.pop(0)
            if self.closed:
                raise websocket.WebSocketConnectionClosedException("fake ws closed")
            self.cv.wait(timeout=max(0.01, min(self.timeout, 0.2)))
            if self.recv_error is not None:
                err = self.recv_error
                self.recv_error = None
                raise err
            if self.incoming:
                return self.incoming.pop(0)
            if self.closed:
                raise websocket.WebSocketConnectionClosedException("fake ws closed")
            raise websocket.WebSocketTimeoutException("fake recv timeout")

    def close(self):
        self.closed = True
        with self.cv:
            self.cv.notify_all()

    def push_json(self, msg: dict):
        with self.cv:
            self.incoming.append(json.dumps(msg, ensure_ascii=False))
            self.cv.notify_all()

    def force_recv_error(self, exc: BaseException):
        with self.cv:
            self.recv_error = exc
            self.cv.notify_all()


class FakeVidu:
    def __init__(self):
        self.lock = threading.RLock()
        self.create_calls: list[dict] = []
        self.create_exception: BaseException | None = None
        self.create_block: threading.Event | None = None
        self.create_entered = threading.Event()
        self.create_response_override = None  # dict or callable(call_index)
        self.lives: dict[str, dict] = {}
        self.get_live_calls: list[tuple] = []
        self.get_live_sequence: list = []
        self.get_live_default = None  # callable(live_id, timeout) -> (code,obj)
        self.get_live_block: threading.Event | None = None
        self.get_live_entered = threading.Event()
        self.ws_connections: list[FakeWS] = []
        self.ws_behavior = None  # callable(ws_index, live_id, conn_id) -> dict
        self.ws_connect_error: BaseException | None = None
        self.frames: list[dict] = []
        self.binary_frames: list[dict] = []
        self.interrupts: list[dict] = []
        self.on_ws_send_json = None
        self.on_ws_send_binary = None
        self.on_ws_recv = None
        self.ack_timeout = 0.5
        self._live_seq = 0

    def create_fn(self, image_path, out_session, redacted_out, resolution, recording, idle_motion=None):
        idx = len(self.create_calls)
        call = {
            "index": idx, "image": str(image_path), "out_session": str(out_session),
            "redacted_out": str(redacted_out), "resolution": resolution, "recording": recording,
            "idle_motion": idle_motion, "ts": time.time(),
        }
        self.create_calls.append(call)
        self.create_entered.set()
        if self.create_block is not None:
            self.create_block.wait(timeout=10)
        if self.create_exception is not None:
            exc = self.create_exception
            self.create_exception = None
            raise exc
        override = self.create_response_override
        if callable(override):
            resp = override(idx)
        else:
            resp = override
        if resp is None:
            self._live_seq += 1
            live_id = f"fake-live-{self._live_seq}-{uuid.uuid4().hex[:6]}"
            resp = {
                "live": {"id": live_id, "status": "waiting", "model": "vidu-s3", "resolution": resolution},
                "client_secret": f"secret-{live_id}",
                "managed_rtc": {
                    "provider": "artc", "app_id": "app-test", "channel_id": f"ch-{live_id}",
                    "user_id": f"u-{live_id}", "token": f"rtc-token-{live_id}",
                },
            }
            with self.lock:
                self.lives[live_id] = {
                    "status": "waiting", "billed_seconds": None, "credits_cost": None,
                    "close_reason": None, "client_secret": f"secret-{live_id}",
                    "pushes": [],
                }
        elif isinstance(resp, dict) and (resp.get("live") or {}).get("id") and (resp.get("client_secret")):
            lid = resp["live"]["id"]
            with self.lock:
                self.lives.setdefault(lid, {
                    "status": "waiting", "billed_seconds": None, "credits_cost": None,
                    "close_reason": None, "client_secret": resp.get("client_secret"),
                })
        out_session = Path(out_session)
        out_session.parent.mkdir(parents=True, exist_ok=True)
        if isinstance(resp, dict):
            out_session.write_text(json.dumps(resp, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
            try:
                out_session.chmod(0o600)
            except OSError:
                pass
        if redacted_out:
            ro = Path(redacted_out)
            ro.parent.mkdir(parents=True, exist_ok=True)
            ro.write_text(json.dumps({
                "live": {k: (resp.get("live") or {}).get(k) for k in ("id", "status", "model", "resolution")} if isinstance(resp, dict) else {},
                "managed_rtc": {k: (resp.get("managed_rtc") or {}).get(k) for k in ("provider", "channel_id", "user_id")} if isinstance(resp, dict) else {},
                "client_secret_present": bool(isinstance(resp, dict) and resp.get("client_secret")),
            }, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
        return {"live": (resp.get("live") or {}) if isinstance(resp, dict) else {}, "managed_rtc": {"provider": "artc"} if isinstance(resp, dict) else {}}

    def get_live_fn(self, live_id, timeout=8):
        self.get_live_calls.append((live_id, timeout, time.time()))
        self.get_live_entered.set()
        if self.get_live_block is not None:
            self.get_live_block.wait(timeout=30)
        if self.get_live_sequence:
            item = self.get_live_sequence.pop(0)
            if callable(item):
                return item(live_id, timeout)
            if isinstance(item, BaseException):
                raise item
            return item
        if self.get_live_default is not None:
            return self.get_live_default(live_id, timeout)
        with self.lock:
            live = self.lives.get(live_id)
            if not live:
                return (404, {"message": "not found"})
            return (200, {"live": {
                "id": live_id, "status": live["status"],
                "billed_seconds": live.get("billed_seconds"),
                "credits_cost": live.get("credits_cost"),
                "close_reason": live.get("close_reason"),
            }})

    def ws_connect(self, url, timeout=10):
        if self.ws_connect_error is not None:
            exc = self.ws_connect_error
            self.ws_connect_error = None
            raise exc
        parsed = urllib.parse.urlparse(url)
        parts = parsed.path.rstrip("/").split("/")
        live_id = parts[-2] if len(parts) >= 2 else ""
        q = urllib.parse.parse_qs(parsed.query)
        conn_id = (q.get("conn_id") or [""])[0]
        secret = (q.get("client_secret") or [""])[0]
        idx = len(self.ws_connections)
        behavior = {}
        if self.ws_behavior:
            behavior = self.ws_behavior(idx, live_id, conn_id) or {}
        ws = FakeWS(self, live_id, conn_id, secret, behavior)
        self.ws_connections.append(ws)
        with self.lock:
            if live_id in self.lives:
                self.lives[live_id]["status"] = self.lives[live_id].get("status", "waiting")
                self.lives[live_id]["ws"] = ws
        return ws

    def mark_ended(self, live_id, close_reason="client_hangup"):
        with self.lock:
            live = self.lives.setdefault(live_id, {"status": "ended"})
            live["status"] = "ended"
            live["close_reason"] = close_reason
            if live.get("billed_seconds") is None:
                live["billed_seconds"] = 6
                live["credits_cost"] = 6
            live["ended_at"] = time.time()

    def set_live_status(self, live_id, status, **fields):
        with self.lock:
            live = self.lives.setdefault(live_id, {"status": status})
            live["status"] = status
            live.update(fields)

    def active_ws(self, live_id):
        for ws in reversed(self.ws_connections):
            if ws.live_id == live_id and not ws.closed:
                return ws
        return None

    def push_type6(self, live_id):
        ws = self.active_ws(live_id)
        self.set_live_status(live_id, "ended", billed_seconds=3, credits_cost=3, close_reason="user_end")
        if ws:
            ws.push_json({"type": 6, "live_id": live_id, "payload": {}})

    def ws_for(self, live_id):
        return [w for w in self.ws_connections if w.live_id == live_id]


class FakeLLM:
    def __init__(self, reply=None):
        self.calls: list[list[dict]] = []
        self.reply = reply or {"say": "收到，先把雨伞的试工安排上。", "action_decision": "execute", "action": "wave", "emotion": "happy", "song": False}
        self.responses: list = []  # items: (status, data) or callable(messages)->tuple
        self.on_chat = None  # callable(fake_llm, messages)
        self.reply_fn = None  # callable(fake_llm, messages) -> reply dict
        self.lock = threading.RLock()

    def factory(self, key_file, model):
        return self

    def chat(self, messages, max_tokens=1024, temperature=0.85):
        with self.lock:
            call_idx = len(self.calls)
            self.calls.append(messages)
        if self.on_chat is not None:
            self.on_chat(self, messages)
        with self.lock:
            if self.responses:
                item = self.responses.pop(0)
            else:
                item = None
        if callable(item):
            return item(self, messages)
        if item is not None:
            status, data = item[:2]
            raw = item[2] if len(item) > 2 else json.dumps(data, ensure_ascii=False)
            return status, data, 0.01, raw
        reply_obj = self.reply_fn(self, messages) if self.reply_fn is not None else self.reply
        content = json.dumps(reply_obj, ensure_ascii=False)
        data = {"choices": [{"message": {"content": content}}], "usage": {"prompt_tokens": 10, "completion_tokens": 10}}
        return 200, data, 0.01, content


class FakeTTS:
    def __init__(self, pcm_bytes: int = 9600):
        self.pcm_bytes = pcm_bytes
        self.calls: list[dict] = []
        self.on_tts = None
        self.error: BaseException | None = None
        self.lock = threading.RLock()

    def __call__(self, text, out_dir, *, voice, key_file, instruction=None):
        with self.lock:
            idx = len(self.calls)
            self.calls.append({"text": text, "out_dir": str(out_dir), "voice": voice, "key_file": str(key_file), "index": idx})
            if instruction is not None:
                self.calls[-1]["instruction"] = instruction
        if self.on_tts is not None:
            self.on_tts(self, text, idx)
        if self.error is not None:
            exc = self.error
            self.error = None
            raise exc
        out_dir = Path(out_dir)
        out_dir.mkdir(parents=True, exist_ok=True)
        pcm_path = out_dir / f"qwen-fake-{uuid.uuid4().hex[:8]}.pcm"
        pcm_path.write_bytes(b"\x00\x01" * (self.pcm_bytes // 2))
        return {
            "engine": "fake-tts", "model": "fake", "voice": voice, "text": text,
            "pcm_path": str(pcm_path), "pcm_bytes": self.pcm_bytes,
            "audio_duration_s": self.pcm_bytes / 2 / 24.0 / 1000.0,
            "tts_s": 0.01, "ffmpeg_s": 0.0,
        }


def fast_sleep(record: list | None = None):
    def _sleep(seconds):
        if record is not None:
            record.append(seconds)
        if seconds > 0:
            time.sleep(min(seconds, 0.002))
    return _sleep
