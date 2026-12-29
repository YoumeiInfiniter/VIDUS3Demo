#!/usr/bin/env python3
"""本地 HTTP 服务离线验收：令牌/公开状态最小化/控制绑定/voice 限制/失败语义/退出挂断（临时端口）。"""
from __future__ import annotations

import json
import os
import sys
import tempfile
import threading
import time
import unittest
import urllib.error
import urllib.request
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
from fake_providers import FakeLLM, FakeTTS, FakeVidu, ensure_isolated_env, fast_sleep, install_network_guard

ensure_isolated_env()
install_network_guard()

import console_server  # noqa: E402
from live_pipeline import HARNESS_VERSION, LiveEngine  # noqa: E402


def req(base: str, method: str, path: str, *, token: str | None = None, body=None, raw: bytes | None = None, content_type: str = "application/json"):
    data = raw
    headers = {}
    if data is None and body is not None:
        data = json.dumps(body, ensure_ascii=False).encode("utf-8")
    if data is not None:
        headers["Content-Type"] = content_type
    if token:
        headers["X-Console-Token"] = token
    r = urllib.request.Request(base + path, data=data, headers=headers, method=method)
    try:
        with urllib.request.urlopen(r, timeout=5) as resp:
            raw_body = resp.read().decode("utf-8", "replace")
            return resp.status, (json.loads(raw_body) if raw_body and "json" in (resp.headers.get("Content-Type") or "") else raw_body)
    except urllib.error.HTTPError as e:
        raw_body = e.read().decode("utf-8", "replace")
        try:
            parsed = json.loads(raw_body)
        except Exception:
            parsed = raw_body
        return e.code, parsed


class ServerTests(unittest.TestCase):
    def setUp(self):
        self.tmp = Path(tempfile.mkdtemp(prefix="v01-server-"))
        self.root = self.tmp / "root"
        (self.root / "cache").mkdir(parents=True)
        (self.root / "rec").mkdir(parents=True)
        (self.root / "tts").mkdir(parents=True)
        self.vidu = FakeVidu()
        self.llm = FakeLLM()
        self.tts = FakeTTS()
        self.engine = LiveEngine(
            cache_root=self.root / "cache", record_dir=self.root / "rec", tts_out_dir=self.root / "tts",
            create_fn=self.vidu.create_fn, get_live_fn=self.vidu.get_live_fn, ws_connect_fn=self.vidu.ws_connect,
            llm_factory=self.llm.factory, tts_fn=self.tts, voice_id_fn=lambda _f: "test-voice",
            sleep_fn=fast_sleep(), hangup_settle_seconds=0.0, pcm_chunk_interval=0.002, pcm_tail_chunks=1,
            stop_confirm_seconds=0.3, stop_wait_seconds=1.2, watchdog_interval=0.02, heartbeat_timeout_seconds=5.0,
            max_session_seconds=20.0, stop_margin_seconds=1.0, ack_timeout_seconds=0.12,
            verify_timeout_seconds=0.2, turn_wait_seconds=1.0,
        )
        self.voice_dir = self.tmp / "voice"
        self.old_voice_dir = console_server.VOICE_DIR
        self.old_max = console_server.ASR_MAX_UPLOAD_BYTES
        self.old_transcribe = console_server.TRANSCRIBE_FN
        console_server.VOICE_DIR = self.voice_dir
        self.srv = console_server.create_server("127.0.0.1", 0, engine=self.engine)
        self.port = self.srv.server_address[1]
        self.base = f"http://127.0.0.1:{self.port}"
        self.thread = threading.Thread(target=self.srv.serve_forever, kwargs={"poll_interval": 0.05}, daemon=True)
        self.thread.start()
        self.token = console_server.LOCAL_TOKEN

    def tearDown(self):
        try:
            self.engine.shutdown_for_exit(timeout=0.3)
        except Exception:
            pass
        try:
            self.srv.shutdown()
            self.srv.server_close()
        except Exception:
            pass
        self.thread.join(timeout=1.0)
        console_server.VOICE_DIR = self.old_voice_dir
        console_server.ASR_MAX_UPLOAD_BYTES = self.old_max
        console_server.TRANSCRIBE_FN = self.old_transcribe

    def test_viewer_frame_auth_and_invalid_sample(self):
        path = "/api/vidu/viewer-frames"
        self.assertEqual(req(self.base, "POST", path, body={})[0], 401)
        self.assertEqual(req(self.base, "POST", path, token=self.token, body={})[0], 400)

    def test_status_minimal_auth_and_static_privacy(self):
        # token 文件在临时 HOME（环境变量）且 600
        self.assertTrue(console_server.TOKEN_FILE.exists(), "token file written")
        self.assertEqual(console_server.TOKEN_FILE.stat().st_mode & 0o777, 0o600)
        self.assertTrue(str(console_server.TOKEN_FILE).startswith(os.environ["HOME"]), f"token={console_server.TOKEN_FILE} home={os.environ.get('HOME')} envfile={os.environ.get('CONSOLE_TOKEN_FILE')}")
        code, data = req(self.base, "GET", "/api/vidu/status")
        self.assertEqual(code, 200)
        self.assertEqual(data["version"], HARNESS_VERSION)
        self.assertEqual(data["state"], "idle")
        for key in ("managed_rtc", "last_turn", "tts_voice", "model", "tts_model", "session_id", "history_len", "client_id"):
            self.assertNotIn(key, data)
        code, _ = req(self.base, "GET", "/api/session")
        self.assertEqual(code, 401)
        code, data = req(self.base, "GET", "/api/session", token=self.token)
        self.assertEqual(code, 200)
        self.assertFalse(data["active"])
        code, html = req(self.base, "GET", "/console.html")
        self.assertEqual(code, 200)
        self.assertIn(f'<meta name="console-token" content="{self.token}">', html)
        for p in ("/harness.py", "/live_pipeline.py", "/%E6%9C%AC%E5%9C%B0%E8%BE%93%E5%87%BA/", "/scenarios/one_minute_demo.json"):
            code, _ = req(self.base, "GET", p)
            self.assertEqual(code, 404, f"static must not expose {p}")

    def test_start_idempotent_binding_heartbeat_interrupt_stale_stop_and_emergency(self):
        # 无令牌不能 start
        code, data = req(self.base, "POST", "/api/vidu/start", body={"request_id": "r1", "client_id": "c1"})
        self.assertEqual(code, 401)
        self.assertEqual(len(self.vidu.create_calls), 0)
        code, started = req(self.base, "POST", "/api/vidu/start", token=self.token, body={"request_id": "r1", "client_id": "c1"})
        self.assertEqual(code, 200, started)
        self.assertTrue(started["active"])
        sid, lid = started["session_id"], started["live_id"]
        preview = {"session_id": sid, "client_id": "c1", "texts": ["还记得之前那首歌吗"]}
        self.assertEqual(req(self.base, "POST", "/api/memory/prepare", body=preview)[0], 401)
        code, info = req(self.base, "POST", "/api/memory/prepare", token=self.token, body=preview)
        self.assertEqual((code, info["mode"]), (200, "rules"))
        self.assertIn("managed_rtc", started)
        self.assertEqual(len(self.vidu.create_calls), 1)
        # 相同 request_id 幂等，不重复创建
        code, again = req(self.base, "POST", "/api/vidu/start", token=self.token, body={"request_id": "r1", "client_id": "c1"})
        self.assertEqual(code, 200)
        self.assertTrue(again.get("idempotent"))
        self.assertEqual(again["live_id"], lid)
        self.assertEqual(len(self.vidu.create_calls), 1)
        # 公开状态最小化，鉴权 session 才含 RTC
        code, pub = req(self.base, "GET", "/api/vidu/status")
        self.assertTrue(pub["active"])
        self.assertNotIn("managed_rtc", pub)
        self.assertNotIn("session_id", pub)
        self.assertNotIn("last_turn", pub)
        self.assertNotIn("tts_voice", pub)
        code, priv = req(self.base, "GET", "/api/session", token=self.token)
        self.assertIn("managed_rtc", priv)
        self.assertEqual(priv["session_id"], sid)
        # 心跳：只更新本地租约（无 get_live 查询），旧 session 不能续租
        calls_before = len(self.vidu.get_live_calls)
        code, hb = req(self.base, "POST", "/api/vidu/heartbeat", token=self.token, body={"session_id": sid, "client_id": "c1"})
        self.assertEqual(code, 200)
        self.assertTrue(hb["lease_updated"])
        self.assertFalse(hb["stale"])
        code, hb_old = req(self.base, "POST", "/api/vidu/heartbeat", token=self.token, body={"session_id": "old-session", "client_id": "old"})
        self.assertEqual(code, 200)
        self.assertTrue(hb_old["stale"])
        self.assertFalse(hb_old["lease_updated"])
        self.assertEqual(len(self.vidu.get_live_calls), calls_before)
        # 回合绑定：缺 session/旧 session 拒绝；正确 session 正常
        focus = {"kind": "normal", "reason": "内部权重 100", "events": [{"speaker": "甲", "text": "你好", "kind": "normal"}]}
        code, data = req(self.base, "POST", "/api/turn", token=self.token, body={"focus": focus, "config": {}})
        self.assertEqual(code, 400)
        self.assertEqual(data["code"], "missing_session_id")
        code, data = req(self.base, "POST", "/api/turn", token=self.token, body={"focus": focus, "config": {}, "session_id": "old-session", "request_id": "t0", "turn_id": "t0"})
        self.assertEqual(code, 409)
        self.assertEqual(data["code"], "stale_session")
        code, turn = req(self.base, "POST", "/api/turn", token=self.token, body={"focus": focus, "config": {}, "session_id": sid, "client_id": "c1", "request_id": "t1", "turn_id": "turn-1"})
        self.assertEqual(code, 200, turn)
        self.assertTrue(turn["ok"])
        self.assertEqual(turn["session_id"], sid)
        self.assertEqual(turn["turn_id"], "turn-1")
        # 旧会话打断 409 stale，不影响当前场；正确目标 type7 一次
        code, data = req(self.base, "POST", "/api/vidu/interrupt", token=self.token, body={"session_id": "old-session", "turn_id": "x"})
        self.assertEqual(code, 409)
        self.assertTrue(data["stale"])
        self.assertEqual(sum(1 for f in self.vidu.frames if f["frame"].get("type") == 7), 0)
        code, data = req(self.base, "POST", "/api/vidu/interrupt", token=self.token, body={"session_id": sid, "client_id": "c1", "turn_id": "voice-1"})
        self.assertEqual(code, 200)
        self.assertTrue(data["type7_sent"])
        self.assertEqual(sum(1 for f in self.vidu.frames if f["frame"].get("type") == 7), 1)
        # 旧 stop / 旧 beacon 目标不伤新场（stop 免令牌）
        code, stale = req(self.base, "POST", "/api/vidu/stop", body={"session_id": "old-session", "target_request_id": "old-req"})
        self.assertEqual(code, 200)
        self.assertTrue(stale["stale"])
        # 只带旧 target_request_id（无 session_id，如连接中旧页 beacon）也不能停新场
        code, stale2 = req(self.base, "POST", "/api/vidu/stop", body={"target_request_id": "old-req"})
        self.assertEqual(code, 200)
        self.assertTrue(stale2["stale"])
        self.assertTrue(self.engine.snapshot()["active"])
        self.assertFalse(any(f["frame"].get("type") == 5 for f in self.vidu.frames))
        # 正确 session 停止（无令牌），重复 stop 幂等
        code, stopped = req(self.base, "POST", "/api/vidu/stop", body={"session_id": sid, "target_request_id": "r1", "request_id": "stop-1"})
        self.assertEqual(code, 200)
        self.assertTrue(stopped["ended"])
        self.assertEqual(sum(1 for f in self.vidu.frames if f["frame"].get("type") == 5), 1)
        code, stopped2 = req(self.base, "POST", "/api/vidu/stop", body={"session_id": sid})
        self.assertEqual(code, 200)
        self.assertTrue(stopped2["ended"])
        self.assertTrue(stopped2.get("idempotent"))
        self.assertEqual(sum(1 for f in self.vidu.frames if f["frame"].get("type") == 5), 1)
        # 新场 + 本机紧急停止（空 body、免令牌）
        code, started2 = req(self.base, "POST", "/api/vidu/start", token=self.token, body={"request_id": "r2", "client_id": "c1"})
        self.assertEqual(code, 200)
        self.assertEqual(len(self.vidu.create_calls), 2)
        code, em = req(self.base, "POST", "/api/vidu/stop", body={})
        self.assertEqual(code, 200)
        self.assertTrue(em["ended"])
        self.assertEqual(em["session_id"], started2["session_id"])

    def test_start_failure_systemexit_returns_json_and_verify_releases(self):
        self.vidu.create_exception = SystemExit("boom")
        code, data = req(self.base, "POST", "/api/vidu/start", token=self.token, body={"request_id": "rx", "client_id": "c"})
        self.assertEqual(code, 502)
        self.assertFalse(data["ok"])
        self.assertEqual(data["code"], "create_failed")
        self.assertTrue(data["verify_required"])
        # 未知待核查期间再开被拦，创建次数仍 1
        code, data2 = req(self.base, "POST", "/api/vidu/start", token=self.token, body={"request_id": "rx2", "client_id": "c"})
        self.assertEqual(code, 409)
        self.assertEqual(data2["code"], "verify_required")
        self.assertEqual(len(self.vidu.create_calls), 1)
        # 公开状态显示待核查
        code, pub = req(self.base, "GET", "/api/vidu/status")
        self.assertTrue(pub["verify_required"])
        self.assertEqual(pub["state"], "pending")
        # 无 live_id 的未知不能靠 verify 自动清除
        code, v = req(self.base, "POST", "/api/vidu/verify", token=self.token, body={})
        self.assertEqual(code, 200)
        self.assertTrue(v["verify_required"])
        self.assertIn("missing_live_id", v.get("error") or "")

    def test_voice_limits_failure_cleanup_success_and_retention(self):
        # 未授权
        code, data = req(self.base, "POST", "/api/voice", raw=b"abc", content_type="audio/webm")
        self.assertEqual(code, 401)
        # 空体
        code, data = req(self.base, "POST", "/api/voice", token=self.token, raw=b"", content_type="audio/webm")
        self.assertEqual(code, 400)
        self.assertFalse(data["ok"])
        # 体积上限
        console_server.ASR_MAX_UPLOAD_BYTES = 50
        code, data = req(self.base, "POST", "/api/voice", token=self.token, raw=b"x" * 51, content_type="audio/webm")
        self.assertEqual(code, 413)
        self.assertFalse(data["ok"])
        self.assertEqual(data["code"], "upload_too_large")
        console_server.ASR_MAX_UPLOAD_BYTES = self.old_max
        # ASR 失败 -> ok=false, 文件清理
        def fail(_path):
            raise TimeoutError("decode timeout")

        def empty(_path):
            return {"text": "   ", "total_s": 0.1}

        console_server.TRANSCRIBE_FN = fail
        code, data = req(self.base, "POST", "/api/voice", token=self.token, raw=b"audio-bytes", content_type="audio/webm")
        self.assertEqual(code, 200)
        self.assertFalse(data["ok"])
        self.assertFalse(data["saved"])
        self.assertIn("ASR failed", data["error"])
        self.assertEqual(list(self.voice_dir.glob("ptt-*")) if self.voice_dir.exists() else [], [])
        # 空转写 -> ok=false，不注入
        console_server.TRANSCRIBE_FN = empty
        code, data = req(self.base, "POST", "/api/voice", token=self.token, raw=b"audio-bytes", content_type="audio/webm")
        self.assertEqual(code, 200)
        self.assertFalse(data["ok"])
        self.assertIn("empty transcript", data["error"])
        # 成功 + 旧文件保留期清理 + 权限 600
        old = self.voice_dir / "ptt-old.webm"
        self.voice_dir.mkdir(parents=True, exist_ok=True)
        old.write_bytes(b"old")
        os.utime(old, (time.time() - 48 * 3600, time.time() - 48 * 3600))
        console_server.TRANSCRIBE_FN = lambda _p: {"text": " 你好世界 ", "total_s": 0.2, "input_audio_s": 1.0, "model": "fake-asr"}
        code, data = req(self.base, "POST", "/api/voice", token=self.token, raw=b"audio-bytes", content_type="audio/webm")
        self.assertEqual(code, 200)
        self.assertTrue(data["ok"], data)
        self.assertEqual(data["text"], "你好世界")
        self.assertTrue(data["saved"])
        self.assertFalse(old.exists(), "old voice files retired")
        new_files = list(self.voice_dir.glob("ptt-*"))
        self.assertEqual(len(new_files), 1)
        self.assertEqual(new_files[0].stat().st_mode & 0o777, 0o600)
        self.assertEqual(new_files[0].read_bytes(), b"audio-bytes")
        # voice/status 公开信息：默认关闭 ASR 提示
        code, st = req(self.base, "GET", "/api/voice/status")
        self.assertFalse(st["asr_default_enabled"])
        self.assertEqual(st["version"], HARNESS_VERSION)


if __name__ == "__main__":
    unittest.main(verbosity=2)
