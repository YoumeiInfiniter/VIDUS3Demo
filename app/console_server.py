#!/usr/bin/env python3
"""直播控制台本地服务（127.0.0.1:8778）：静态页 + ASR + 真实 MVP 链路（v0.1 安全修复）。

- 写接口/会话详情需 X-Console-Token；/api/vidu/stop 为保留的本机紧急停止入口（免令牌，按目标绑定，旧 stop/beacon 不伤新场）。
- /api/vidu/status 只返回最小公开状态；last_turn/音色/managed_rtc 等只在鉴权 /api/session 与 start/verify 响应中。
- /api/voice 限制体积并返回明确失败；服务正常退出时尽力挂断未结束会话。
"""
from __future__ import annotations

import argparse
import json
import os
import secrets
import signal
import threading
import time
import uuid
from http.server import SimpleHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import parse_qs, urlparse

from asr_omni import transcribe_file
from live_pipeline import ENGINE, HARNESS_VERSION, LiveError, exclude_proxy_env
from voice_manager import VOICE_MANAGER, VoiceError, MAX_AUDIO_BYTES
from gesture_library import public_library
import session_review
from bili_live import Bridge

HERE = Path(__file__).resolve().parent
TOPIC_SCENARIO_FILES = {
    "christmas_gifts_queue.json",
    "wish_gifts_queue.json",
    "english_learning_queue.json",
    "christmas_to_english_timeline.json",
}
VOICE_DIR = Path(os.environ.get("CONSOLE_VOICE_DIR") or (HERE / "本地输出" / "voice"))
TOKEN_FILE = Path(os.environ.get("CONSOLE_TOKEN_FILE") or (Path.home() / ".vidus3demo" / "console_token"))
LOCAL_TOKEN = secrets.token_urlsafe(24)
VOICE_RETENTION_HOURS = float(os.environ.get("ASR_AUDIO_RETENTION_HOURS", "24"))
ASR_MAX_UPLOAD_BYTES = int(os.environ.get("ASR_MAX_UPLOAD_BYTES", str(2_000_000)))
ASR_MAX_DURATION_SECONDS = float(os.environ.get("ASR_MAX_DURATION_SECONDS", "20"))
TRANSCRIBE_FN = transcribe_file
_token_written = False


def ensure_token_file() -> None:
    global _token_written
    if _token_written:
        return
    try:
        TOKEN_FILE.parent.mkdir(parents=True, exist_ok=True)
        TOKEN_FILE.write_text(LOCAL_TOKEN, encoding="utf-8")
        TOKEN_FILE.chmod(0o600)
        _token_written = True
    except OSError:
        pass


def _cleanup_old_voice_files() -> None:
    try:
        cutoff = time.time() - max(0.0, VOICE_RETENTION_HOURS) * 3600
        for old in VOICE_DIR.glob("ptt-*"):
            try:
                if old.is_file() and old.stat().st_mtime < cutoff:
                    old.unlink()
            except OSError:
                pass
    except OSError:
        pass


class Handler(SimpleHTTPRequestHandler):
    def __init__(self, *args, **kwargs):
        self._console_html = None
        super().__init__(*args, directory=str(HERE), **kwargs)

    def log_message(self, fmt, *args):
        return

    @property
    def engine(self):
        return getattr(self.server, "engine", ENGINE)

    def _send_json(self, obj, code=200):
        body = json.dumps(obj, ensure_ascii=False).encode("utf-8")
        try:
            self.send_response(code)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Content-Length", str(len(body)))
            self.send_header("Cache-Control", "no-store")
            self.send_header("X-Content-Type-Options", "nosniff")
            self.end_headers()
            self.wfile.write(body)
        except (BrokenPipeError, ConnectionResetError):
            pass

    def _read_json(self):
        try:
            length = int(self.headers.get("Content-Length") or 0)
        except ValueError:
            length = 0
        if length <= 0:
            return {}
        if length > 1_000_000:
            self.close_connection = True
            return {}
        raw = self.rfile.read(length)
        try:
            data = json.loads(raw.decode("utf-8", "replace") or "{}")
            return data if isinstance(data, dict) else {}
        except Exception:
            return {}

    def _authorized(self) -> bool:
        supplied = self.headers.get("X-Console-Token") or ""
        return bool(supplied) and secrets.compare_digest(supplied, LOCAL_TOKEN)

    def _require_token(self) -> bool:
        if self._authorized():
            return True
        self._send_json({"ok": False, "error": "unauthorized tool request (reload console page after server restart)", "code": "unauthorized"}, 401)
        return False

    def _send_live_error(self, e: LiveError):
        body = dict(e.extra or {})
        body.update({"ok": False, "error": str(e), "code": e.code})
        self._send_json(body, e.http_status)

    def _local_request(self):
        # 控制台只在回环地址提供服务。保留不带 Origin 的本机急停。
        host = self.headers.get("Host", "")
        port = self.server.server_port
        origin = self.headers.get("Origin")
        allowed = {f"127.0.0.1:{port}", f"localhost:{port}"}
        if host not in allowed or (origin and origin != "http://" + host):
            self.close_connection = True
            self._send_json({"ok": False, "error": "仅接受本机同源请求"}, 403)
            return False
        return True

    def do_HEAD(self):
        self.send_error(405)

    def do_GET(self):  # noqa: N802
        if not self._local_request():
            return
        path = self.path.split("?", 1)[0]
        if path == "/api/vidu/status":
            self._send_json(self.engine.snapshot(include_rtc=False, private=False))
            return
        if path == "/api/version":
            self._send_json({"ok": True, "version": HARNESS_VERSION})
            return
        if path == "/api/settings":
            if self._require_token():
                self._send_json(self.engine.service_settings())
            return
        if path == "/api/review":
            if not self._require_token():
                return
            try:
                root = self.engine._archive_dir
                show = parse_qs(urlparse(self.path).query).get("show", [""])[0]
                result = session_review.detail(root, show) if show else session_review.catalog(root)
                self._send_json({"ok": True, **result})
            except (OSError, ValueError, TypeError, RecursionError):
                self._send_json({"ok": False, "error": "场次不存在或无法读取，请刷新列表。"}, 404)
            return
        if path == "/api/session":
            if not self._require_token():
                return
            self._send_json(self.engine.snapshot(include_rtc=True, private=True))
            return
        if path == "/api/avatar":
            if not self._require_token():
                return
            try:
                self._send_json(self.engine.avatar_info())
            except Exception as e:  # noqa: BLE001
                self._send_json({"ok": False, "error": f"{type(e).__name__}: {e}"}, 500)
            return
        if path == "/api/avatar/preview":
            if not self._require_token():
                return
            try:
                img = Path(self.engine.avatar_path())
                data = img.read_bytes()
                if len(data) > 10 * 1024 * 1024:
                    self._send_json({"ok": False, "error": "avatar preview too large"}, 413)
                    return
                low = str(img).lower()
                ctype = "image/png" if low.endswith(".png") else ("image/webp" if low.endswith(".webp") else "image/jpeg")
                self.send_response(200)
                self.send_header("Content-Type", ctype)
                self.send_header("Content-Length", str(len(data)))
                self.send_header("Cache-Control", "no-store")
                self.end_headers()
                self.wfile.write(data)
            except Exception as e:  # noqa: BLE001
                self._send_json({"ok": False, "error": f"{type(e).__name__}: {e}"}, 404)
            return
        if path == "/api/vidu/playback":
            if not self._require_token():
                return
            q = parse_qs(urlparse(self.path).query)
            try:
                self._send_json(self.engine.playback_state(
                    session_id=(q.get("session_id") or [None])[0],
                    client_id=(q.get("client_id") or [None])[0],
                ))
            except Exception as e:  # noqa: BLE001
                self._send_json({"ok": False, "error": f"{type(e).__name__}: {e}"}, 500)
            return
        if path == "/api/gestures":
            if not self._require_token():
                return
            try:
                self._send_json(public_library())
            except Exception as e:  # noqa: BLE001
                self._send_json({"ok": False, "error": f"{type(e).__name__}: {e}"}, 500)
            return
        if path == "/api/tts/voice":
            if not self._require_token():
                return
            try:
                self._send_json(VOICE_MANAGER.info())
            except Exception as e:  # noqa: BLE001
                self._send_json({"ok": False, "error": f"{type(e).__name__}: {e}"}, 500)
            return
        if path == "/api/scenario":
            if not self._require_token():
                return
            name = (parse_qs(urlparse(self.path).query).get("name") or [""])[0]
            if name not in TOPIC_SCENARIO_FILES:
                self._send_json({"ok": False, "error": "未知的选题弹幕文件"}, 404)
                return
            fp = HERE / "scenarios" / name
            try:
                data = json.loads(fp.read_text(encoding="utf-8"))
            except Exception as e:  # noqa: BLE001
                self._send_json({"ok": False, "error": f"读取失败: {type(e).__name__}: {e}"}, 500)
                return
            self._send_json(data)
            return
        if path == "/api/voice/status":
            self._send_json({
                "ok": True, "version": HARNESS_VERSION, "asr_default_enabled": False,
                "max_upload_bytes": ASR_MAX_UPLOAD_BYTES, "max_audio_s": ASR_MAX_DURATION_SECONDS,
            })
            return
        if path in ("/", "/console.html", "/settings.html", "/review.html"):
            settings_page = path in ("/settings.html", "/review.html")
            try:
                html = (HERE / (path[1:] if settings_page else "console.html")).read_text(encoding="utf-8")
                meta = f'<meta name="console-token" content="{LOCAL_TOKEN}">'
                if '<meta name="console-token"' not in html:
                    html = html.replace("</head>", meta + "\n</head>", 1)
                html = html.replace("<!-- rtc-sdk -->", '<script defer src="https://g.alicdn.com/apsara-media-box/imp-web-rtc/7.3.4/aliyun-rtc-sdk.js"></script>')
                if not settings_page:
                    panel, script = (HERE / "bili_ui.html").read_text(encoding="utf-8").split("<!-- logic -->")
                    html = html.replace("<!-- bili-panel -->", panel).replace("<!-- bili-script -->", script)
                body = html.encode("utf-8")
            except OSError as e:
                self._send_json({"ok": False, "error": str(e)}, 404)
                return
            self.send_response(200)
            self.send_header("Content-Type", "text/html; charset=utf-8")
            self.send_header("X-Frame-Options", "DENY")
            if settings_page:
                self.send_header("Content-Security-Policy", "default-src 'none'; script-src 'unsafe-inline'; style-src 'unsafe-inline'; connect-src 'self'; form-action 'none'; base-uri 'none'")
            self.send_header("Referrer-Policy", "no-referrer")
            self.send_header("Content-Length", str(len(body)))
            self.send_header("Cache-Control", "no-store")
            self.end_headers()
            try:
                self.wfile.write(body)
            except (BrokenPipeError, ConnectionResetError):
                pass
            return
        self._send_json({"ok": False, "error": "not found"}, 404)

    def do_POST(self):  # noqa: N802
        if not self._local_request():
            return
        path = self.path.split("?", 1)[0]
        if path == "/api/bili":
            if self._require_token():
                self._send_json(self.server.bili.handle(self._read_json()))
            return
        protected = {
            "/api/settings", "/api/review/note", "/api/vidu/viewer-frames",
            "/api/voice", "/api/turn", "/api/memory/prepare", "/api/vidu/start",
            "/api/vidu/heartbeat", "/api/vidu/interrupt", "/api/vidu/verify",
            "/api/avatar", "/api/avatar/reset",
            "/api/tts/voice", "/api/tts/voice/clone", "/api/tts/voice/volc/key", "/api/tts/voice/volc/clone", "/api/tts/voice/volc/query", "/api/vidu/abandon-unconfirmed",
            "/api/vidu/control/action", "/api/vidu/control/background", "/api/vidu/control/remove", "/api/vidu/control/reset",
        }
        if path in protected and not self._require_token():
            return
        if path == "/api/vidu/viewer-frames":
            accepted = self.engine.report_viewer_frames(self._read_json())
            self._send_json({"ok": accepted}, 200 if accepted else 400)
            return
        if path == "/api/review/note":
            try:
                note = session_review.save_note(self.engine._archive_dir, self._read_json())
                if note is None:
                    self._send_json({"ok": False, "error": "这条批注已在其他窗口更新。请先复制草稿，再刷新核对。"}, 409)
                else:
                    self._send_json({"ok": True, "note": note})
            except (OSError, ValueError, TypeError, RecursionError):
                self._send_json({"ok": False, "error": "未保存。请检查批注长度、场次和本地文件。"}, 400)
            return
        if path == "/api/settings":
            body = self._read_json()
            try:
                self._send_json(self.engine.save_service_key(body.get("service"), body.get("key")))
            except LiveError as e:
                self._send_live_error(e)
            return
        if path == "/api/voice":
            self._handle_voice()
            return
        if path == "/api/tts/voice":
            body = self._read_json()
            try:
                result = VOICE_MANAGER.set_current(body.get("voice_id") or "", body.get("name"), body.get("provider"))
                self._send_json(result)
            except VoiceError as e:
                self._send_json({"ok": False, "error": str(e)}, 400)
            except Exception as e:  # noqa: BLE001
                self._send_json({"ok": False, "error": f"{type(e).__name__}: {e}"}, 500)
            return
        if path == "/api/tts/voice/clone":
            self._handle_voice_clone()
            return
        if path == "/api/tts/voice/volc/key":
            body = self._read_json()
            try:
                self.engine.save_service_key("volc", body.get("api_key"))
                self._send_json({"message": "豆包 API Key 已保存到本机。", **VOICE_MANAGER.info()})
            except LiveError as e:
                self._send_live_error(e)
            except Exception as e:  # noqa: BLE001
                self._send_json({"ok": False, "error": f"{type(e).__name__}: {e}"}, 500)
            return
        if path == "/api/tts/voice/volc/clone":
            self._handle_volc_voice_clone()
            return
        if path == "/api/tts/voice/volc/query":
            body = self._read_json()
            try:
                self._send_json(VOICE_MANAGER.volc_query_voice(body.get("speaker_id") or "", body.get("custom_speaker_id") or ""))
            except VoiceError as e:
                self._send_json({"ok": False, "error": str(e)}, 400)
            except Exception as e:  # noqa: BLE001
                self._send_json({"ok": False, "error": f"{type(e).__name__}: {e}"}, 500)
            return
        if path == "/api/avatar":
            self._handle_avatar_upload()
            return
        if path == "/api/vidu/control/action":
            body = self._read_json()
            try:
                self._send_json(self.engine.control_action(
                    body.get("text") or "", session_id=body.get("session_id"), client_id=body.get("client_id"),
                    idle=body.get("source") == "idle", created_ms=body.get("created_ms")))
            except LiveError as e:
                self._send_live_error(e)
            except Exception as e:  # noqa: BLE001
                self._send_json({"ok": False, "error": f"{type(e).__name__}: {e}"}, 500)
            return
        if path == "/api/vidu/control/background":
            self._handle_vidu_background()
            return
        if path == "/api/vidu/control/reset":
            body = self._read_json()
            try:
                self._send_json(self.engine.control_baseline_reset(session_id=body.get("session_id"), client_id=body.get("client_id")))
            except LiveError as e:
                self._send_live_error(e)
            except Exception as e:  # noqa: BLE001
                self._send_json({"ok": False, "error": f"{type(e).__name__}: {e}"}, 500)
            return
        if path == "/api/vidu/control/remove":
            body = self._read_json()
            try:
                self._send_json(self.engine.control_remove_reference(session_id=body.get("session_id"), client_id=body.get("client_id")))
            except LiveError as e:
                self._send_live_error(e)
            except Exception as e:  # noqa: BLE001
                self._send_json({"ok": False, "error": f"{type(e).__name__}: {e}"}, 500)
            return
        if path == "/api/avatar/reset":
            try:
                self._send_json(self.engine.reset_avatar())
            except Exception as e:  # noqa: BLE001
                self._send_json({"ok": False, "error": f"{type(e).__name__}: {e}"}, 500)
            return
        if path == "/api/vidu/start":
            body = self._read_json()
            try:
                result = self.engine.start(request_id=body.get("request_id"), client_id=body.get("client_id"), gesture_profile=body.get("gesture_profile"), show_config=body.get("show_config"))
                self._send_json(result)
            except LiveError as e:
                self._send_live_error(e)
            except Exception as e:  # noqa: BLE001
                self._send_json({"ok": False, "error": f"{type(e).__name__}: {e}", "code": "start_error"}, 500)
            return
        if path == "/api/vidu/stop":
            # 本机紧急停止入口：免令牌；带 session/target_request_id 时只作用于目标场次，过期 stop/beacon 不伤新场。
            body = self._read_json()
            try:
                result = self.engine.stop(
                    reason=str(body.get("reason") or "client_hangup"),
                    session_id=body.get("session_id") or None,
                    request_id=body.get("request_id") or None,
                    client_id=body.get("client_id") or None,
                    target_request_id=body.get("target_request_id") or None,
                )
                self._send_json(result)
            except LiveError as e:
                self._send_live_error(e)
            except Exception as e:  # noqa: BLE001
                self._send_json({"ok": False, "error": f"{type(e).__name__}: {e}", "code": "stop_error"}, 500)
            return
        if path == "/api/vidu/heartbeat":
            body = self._read_json()
            try:
                self._send_json(self.engine.heartbeat(session_id=body.get("session_id"), client_id=body.get("client_id")))
            except Exception as e:  # noqa: BLE001
                self._send_json({"ok": False, "error": f"{type(e).__name__}: {e}"}, 500)
            return
        if path == "/api/vidu/interrupt":
            body = self._read_json()
            try:
                result = self.engine.interrupt(
                    session_id=body.get("session_id"), turn_id=body.get("turn_id"),
                    request_id=body.get("request_id"), client_id=body.get("client_id"),
                    generation=body.get("generation"), reason=str(body.get("reason") or "interrupt"),
                )
                self._send_json(result, 409 if result.get("stale") else 200)
            except Exception as e:  # noqa: BLE001
                self._send_json({"ok": False, "error": f"{type(e).__name__}: {e}"}, 500)
            return
        if path == "/api/vidu/abandon-unconfirmed":
            try:
                self._send_json(self.engine.abandon_unconfirmed_creation())
            except LiveError as e:
                self._send_live_error(e)
            except Exception as e:  # noqa: BLE001
                self._send_json({"ok": False, "error": f"{type(e).__name__}: {e}"}, 500)
            return
        if path == "/api/vidu/verify":
            try:
                self._send_json(self.engine.verify_last())
            except Exception as e:  # noqa: BLE001
                self._send_json({"ok": False, "error": f"{type(e).__name__}: {e}"}, 500)
            return
        if path == "/api/memory/prepare":
            body = self._read_json()
            try:
                self._send_json(self.engine.prepare_memory(
                    body.get("texts"), body.get("session_id"), body.get("client_id")))
            except LiveError as e:
                self._send_live_error(e)
            return
        if path == "/api/turn":
            body = self._read_json()
            try:
                result = self.engine.turn(
                    body.get("focus") if isinstance(body.get("focus"), dict) else {},
                    body.get("config") if isinstance(body.get("config"), dict) else {},
                    session_id=body.get("session_id"), request_id=body.get("request_id"),
                    turn_id=body.get("turn_id"), client_id=body.get("client_id"),
                    interrupt=bool(body.get("interrupt")),
                )
                self._send_json(result, 200 if result.get("ok") else 409)
            except LiveError as e:
                self._send_live_error(e)
            except Exception as e:  # noqa: BLE001
                self._send_json({"ok": False, "error": f"{type(e).__name__}: {e}"}, 500)
            return
        self._send_json({"ok": False, "error": "unknown path"}, 404)

    def _handle_vidu_background(self):
        try:
            length = int(self.headers.get("Content-Length") or 0)
        except ValueError:
            length = 0
        if length <= 0:
            self._send_json({"ok": False, "error": "empty background image"}, 400)
            return
        if length > 8 * 1024 * 1024:
            self.close_connection = True
            self._send_json({"ok": False, "error": "background image too large (>8MB)"}, 413)
            return
        raw = self.rfile.read(length) if length else b""
        q = parse_qs(urlparse(self.path).query)
        name = (q.get("name") or [""])[0]
        session_id = (q.get("session_id") or [None])[0]
        client_id = (q.get("client_id") or [None])[0]
        kind = (q.get("kind") or ["background"])[0]
        try:
            result = self.engine.control_background(raw, self.headers.get("Content-Type") or "", name, session_id=session_id, client_id=client_id, kind=kind)
            self._send_json(result)
        except LiveError as e:
            self._send_live_error(e)
        except Exception as e:  # noqa: BLE001
            self._send_json({"ok": False, "error": f"{type(e).__name__}: {e}"}, 500)

    def _handle_volc_voice_clone(self):
        q = parse_qs(urlparse(self.path).query)
        length = int(self.headers.get("Content-Length") or 0)
        if length <= 0:
            self._send_json({"ok": False, "error": "缺少参考音频"}, 400)
            return
        if length > 10 * 1024 * 1024:
            self._send_json({"ok": False, "error": "豆包参考音频超过 10MB 限制"}, 413)
            return
        raw = self.rfile.read(length)
        try:
            boolv = lambda k: (q.get(k) or ["0"])[0].lower() in ("1", "true", "yes", "on")
            result = VOICE_MANAGER.volc_register_voice(
                raw,
                filename=(q.get("filename") or ["reference.wav"])[0],
                speaker_id=(q.get("speaker_id") or [""])[0],
                custom_speaker_id=(q.get("custom_speaker_id") or [""])[0],
                name=(q.get("voice_name") or [""])[0],
                language=int((q.get("language") or ["0"])[0] or 0),
                prompt_text=(q.get("prompt_text") or [""])[0],
                demo_text=(q.get("demo_text") or [""])[0],
                prosody_boost=boolv("prosody_boost"),
                enable_audio_denoise=boolv("enable_audio_denoise"),
                disable_volume_normalization=boolv("disable_volume_normalization"),
                activate=boolv("activate"),
            )
            self._send_json(result)
        except VoiceError as e:
            self._send_json({"ok": False, "error": str(e)}, 400)
        except Exception as e:  # noqa: BLE001
            self._send_json({"ok": False, "error": f"{type(e).__name__}: {e}"}, 500)

    def _handle_voice_clone(self):
        q = parse_qs(urlparse(self.path).query)
        length = int(self.headers.get("Content-Length") or 0)
        if length <= 0:
            self._send_json({"ok": False, "error": "缺少参考音频"}, 400)
            return
        if length > MAX_AUDIO_BYTES:
            self._send_json({"ok": False, "error": "参考音频超过 20MB 限制"}, 413)
            return
        raw = self.rfile.read(length)
        try:
            result = VOICE_MANAGER.clone_voice(
                raw,
                filename=(q.get("filename") or ["reference.wav"])[0],
                content_type=self.headers.get("Content-Type") or "",
                name=(q.get("voice_name") or [""])[0],
                prefix=(q.get("prefix") or ["myvoice"])[0],
                activate=(q.get("activate") or ["1"])[0] not in ("0", "false", "False"),
            )
            self._send_json(result)
        except VoiceError as e:
            self._send_json({"ok": False, "error": str(e)}, 400)
        except Exception as e:  # noqa: BLE001
            self._send_json({"ok": False, "error": f"{type(e).__name__}: {e}"}, 500)

    def _handle_avatar_upload(self):
        try:
            length = int(self.headers.get("Content-Length") or 0)
        except ValueError:
            length = 0
        if length <= 0:
            self._send_json({"ok": False, "error": "empty avatar upload"}, 400)
            return
        if length > 10 * 1024 * 1024:
            self.close_connection = True
            self._send_json({"ok": False, "error": "avatar upload too large (>10MB)"}, 413)
            return
        raw = self.rfile.read(length) if length else b""
        ctype = (self.headers.get("Content-Type") or "").lower()
        q = parse_qs(urlparse(self.path).query)
        name = (q.get("name") or [""])[0]
        try:
            result = self.engine.save_avatar_upload(raw, ctype, name)
            self._send_json(result)
        except LiveError as e:
            self._send_live_error(e)
        except Exception as e:  # noqa: BLE001
            self._send_json({"ok": False, "error": f"{type(e).__name__}: {e}"}, 500)

    def _handle_voice(self):
        try:
            length = int(self.headers.get("Content-Length") or 0)
        except ValueError:
            length = 0
        ctype = (self.headers.get("Content-Type") or "audio/webm").lower()
        if length <= 0:
            self._send_json({"ok": False, "error": "empty audio upload", "bytes": 0}, 400)
            return
        if length > ASR_MAX_UPLOAD_BYTES:
            self.close_connection = True
            self._send_json({
                "ok": False, "error": f"audio upload too large ({length} > {ASR_MAX_UPLOAD_BYTES} bytes)",
                "code": "upload_too_large", "bytes": length,
            }, 413)
            return
        raw = self.rfile.read(length) if length else b""
        if not raw:
            self._send_json({"ok": False, "error": "empty audio upload", "bytes": 0}, 400)
            return
        ext = "mp4" if ("mp4" in ctype or "m4a" in ctype) else ("wav" if "wav" in ctype else ("mp3" if ("mpeg" in ctype or "mp3" in ctype) else "webm"))
        try:
            VOICE_DIR.mkdir(parents=True, exist_ok=True)
        except OSError as e:
            self._send_json({"ok": False, "error": f"voice dir unavailable: {e}"}, 500)
            return
        _cleanup_old_voice_files()
        target = VOICE_DIR / f"ptt-{uuid.uuid4().hex}.{ext}"
        try:
            target.write_bytes(raw)
            try:
                target.chmod(0o600)
            except OSError:
                pass
        except OSError as e:
            self._send_json({"ok": False, "error": f"save audio failed: {e}"}, 500)
            return
        base = {"bytes": len(raw), "content_type": ctype, "saved": True, "asr": "qwen3.8-omni-flash-realtime"}
        try:
            asr_result = TRANSCRIBE_FN(target)
            text = asr_result.get("text") if isinstance(asr_result, dict) else ""
            if not isinstance(text, str) or not text.strip():
                raise RuntimeError("ASR returned empty transcript")
            result = {
                **base,
                "ok": True,
                "text": text.strip(),
                "asr_total_s": asr_result.get("total_s"),
                "input_audio_s": asr_result.get("input_audio_s"),
                "asr_model": asr_result.get("model"),
                "asr_only": True,
            }
            self._send_json(result)
        except Exception as e:  # noqa: BLE001
            # 失败不保留本次录音，且明确 ok=false（不再把失败包装成成功）
            try:
                target.unlink(missing_ok=True)
            except OSError:
                pass
            self._send_json({
                **base, "ok": False, "saved": False,
                "error": f"ASR failed: {type(e).__name__}: {e}",
                "asr_error": f"{type(e).__name__}: {e}",
                "text": "",
            })


def create_server(host: str = "127.0.0.1", port: int = 0, engine=None) -> ThreadingHTTPServer:
    ensure_token_file()
    srv = ThreadingHTTPServer((host, int(port)), Handler)
    srv.daemon_threads = True
    srv.bili = Bridge()
    srv.engine = engine if engine is not None else ENGINE
    return srv


def main(argv=None) -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--port", type=int, default=int(os.environ.get("CONSOLE_PORT", "8778")))
    args = parser.parse_args(argv)
    os.umask(0o077)
    removed_proxy = exclude_proxy_env()
    print(f"[net] proxy bypass enabled (NO_PROXY=*){' cleared=' + ','.join(removed_proxy) if removed_proxy else ''}", flush=True)
    srv = create_server("127.0.0.1", args.port)
    print(f"console: http://127.0.0.1:{args.port}/console.html", flush=True)

    _last_force_signal = {"t": 0.0, "n": 0}

    def _on_signal(signum, frame):  # noqa: ARG001
        import time as _time
        # 活跃真实会话期间，忽略一次 SIGTERM（外部重启/终端清理工具常用 SIGTERM），避免黑屏和会话被截断。
        # 若 3 秒内连续收到两次信号，或当前没有活跃会话，则允许退出。
        try:
            snap = srv.engine.snapshot(include_rtc=False, private=False)
            active = bool(snap.get("active")) or snap.get("state") in ("active", "starting", "stopping")
        except Exception:
            active = False
        now = _time.monotonic()
        if active and not (now - _last_force_signal["t"] < 3.0):
            _last_force_signal["t"] = now
            _last_force_signal["n"] = signum
            print(f"[signal] {signum} ignored while Vidu session active; stop session from UI/curl first, or send signal twice within 3s to force quit", flush=True)
            return
        print(f"[signal] {signum} accepted; shutting down server", flush=True)
        raise KeyboardInterrupt

    try:
        signal.signal(signal.SIGTERM, _on_signal)
        signal.signal(signal.SIGINT, _on_signal)
        try:
            signal.signal(signal.SIGHUP, signal.SIG_IGN)
        except (AttributeError, ValueError, OSError):
            pass
    except (ValueError, OSError):
        pass
    try:
        srv.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        try:
            srv.engine.shutdown_for_exit(timeout=float(os.environ.get("VIDU_EXIT_SHUTDOWN_SECONDS", "3")))
        except Exception:
            pass
        try:
            srv.bili.close()
            srv.server_close()
        except Exception:
            pass
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
