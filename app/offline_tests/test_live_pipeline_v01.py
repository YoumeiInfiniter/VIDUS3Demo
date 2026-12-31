#!/usr/bin/env python3
"""A1/A2/B1/B2/C1/C2 离线验收：假 Vidu/LLM/TTS，临时 HOME/凭证/目录，不访问第三方。"""
from __future__ import annotations

import concurrent.futures
import json
import os
import sys
import tempfile
import threading
import time
import unittest
import websocket
from unittest.mock import patch
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
from fake_providers import FakeLLM, FakeTTS, FakeVidu, ensure_isolated_env, fast_sleep, install_network_guard

ensure_isolated_env()
install_network_guard()

from live_pipeline import HARNESS_VERSION, LiveEngine, LiveError, exclude_proxy_env  # noqa: E402

FAST_SLEEP = fast_sleep()


def write_pending(cache_dir: Path, **fields) -> Path:
    cache_dir.mkdir(parents=True, exist_ok=True)
    base = {
        "version": 1, "request_id": "req-old", "client_id": "old-page", "session_id": "old-session",
        "live_id": "orig-123", "phase": "active", "status": "unknown", "verify_required": True,
        "created_at_epoch": time.time(), "updated_at": "", "billed_seconds": None,
        "credits_cost": None, "close_reason": None, "last_error": "", "cancel_requested": False,
    }
    base.update(fields)
    path = cache_dir / "live_pending.json"
    path.write_text(json.dumps(base, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    return path


def wait_until(pred, timeout=2.0, interval=0.01):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if pred():
            return True
        time.sleep(interval)
    return bool(pred())


def thread_names(prefixes=("vidu-recv-", "vidu-wd-")):
    return [t.name for t in threading.enumerate() if any(t.name.startswith(p) for p in prefixes)]


class EngineTestBase(unittest.TestCase):
    def setUp(self):
        self.tmp = Path(tempfile.mkdtemp(prefix="v01-test-"))
        self.root_seq = 0
        self._engines = []

    def tearDown(self):
        for eng in reversed(self._engines):
            try:
                snap = eng.snapshot(private=True)
                if snap.get("state") in ("active", "stopping", "pending", "starting"):
                    eng.stop("teardown", session_id=snap.get("session_id"), wait_timeout=0.6)
            except Exception:
                pass
        try:
            import shutil
            shutil.rmtree(self.tmp, ignore_errors=True)
        except Exception:
            pass

    def new_root(self):
        self.root_seq += 1
        r = self.tmp / f"r{self.root_seq}"
        (r / "cache").mkdir(parents=True, exist_ok=True)
        (r / "rec").mkdir(parents=True, exist_ok=True)
        (r / "tts").mkdir(parents=True, exist_ok=True)
        return r

    def make(self, root=None, *, vidu=None, llm=None, tts=None, **overrides):
        root = root or self.new_root()
        vidu = vidu or FakeVidu()
        llm = llm or FakeLLM()
        tts = tts or FakeTTS()
        params = dict(
            cache_root=root / "cache", record_dir=root / "rec", tts_out_dir=root / "tts",
            create_fn=vidu.create_fn, get_live_fn=vidu.get_live_fn, ws_connect_fn=vidu.ws_connect,
            llm_factory=llm.factory, tts_fn=tts, voice_id_fn=lambda _f: "test-voice",
            sleep_fn=FAST_SLEEP, hangup_settle_seconds=0.0,
            pcm_chunk_interval=0.002, pcm_tail_chunks=1,
            stop_confirm_seconds=0.4, stop_wait_seconds=1.5,
            watchdog_interval=0.02, heartbeat_timeout_seconds=5.0,
            max_session_seconds=10.0, stop_margin_seconds=1.0,
            ack_timeout_seconds=0.15, verify_timeout_seconds=0.2, turn_wait_seconds=2.0,
        )
        params.update(overrides)
        eng = LiveEngine(**params)
        self._engines.append(eng)
        return eng, vidu, llm, tts, root


class A1Tests(EngineTestBase):
    def test_exclude_proxy_env_bypasses_ambient_proxy_for_websocket(self):
        from websocket._url import get_proxy_info
        with patch.dict(os.environ, {
            "HTTP_PROXY": "http://127.0.0.1:7897", "HTTPS_PROXY": "http://127.0.0.1:7897",
            "ALL_PROXY": "socks5://127.0.0.1:7897", "http_proxy": "http://127.0.0.1:7897",
            "https_proxy": "http://127.0.0.1:7897", "all_proxy": "socks5://127.0.0.1:7897",
            "NO_PROXY": "", "no_proxy": "",
        }, clear=False):
            self.assertEqual(get_proxy_info("api.vidu.cn", is_secure=True)[0], "127.0.0.1")
            removed = exclude_proxy_env()
            self.assertTrue({"HTTP_PROXY", "HTTPS_PROXY", "ALL_PROXY"} <= set(removed))
            self.assertEqual(os.environ.get("NO_PROXY"), "*")
            self.assertEqual(os.environ.get("no_proxy"), "*")
            self.assertEqual(get_proxy_info("api.vidu.cn", is_secure=True), (None, 0, None))

    def test_A1_restart_query_failures_block_start_verify_original_id_then_ended_allows_one_create(self):
        failures = ("http500", "empty", "missing_status", "timeout")
        for failure in failures:
            with self.subTest(failure=failure):
                root = self.new_root()
                write_pending(root / "cache")
                vidu = FakeVidu()
                block = None
                if failure == "http500":
                    vidu.get_live_default = lambda lid, t: (500, {"message": "upstream"})
                elif failure == "empty":
                    vidu.get_live_default = lambda lid, t: (200, None)
                elif failure == "missing_status":
                    vidu.get_live_default = lambda lid, t: (200, {"live": {"id": lid}})
                else:
                    block = threading.Event()
                    vidu.get_live_default = lambda lid, t: (block.wait(2.0), (0, None))[1]
                eng, _, _, _, _ = self.make(root, vidu=vidu, verify_timeout_seconds=0.15)
                snap = eng.snapshot()
                self.assertEqual(snap["state"], "pending")
                self.assertTrue(snap["verify_required"])
                self.assertFalse(snap["active"])
                res = eng.verify_last()
                self.assertTrue(res["verify_required"], res)
                self.assertFalse(res["query_ok"])
                self.assertTrue(vidu.get_live_calls)
                self.assertTrue(all(c[0] == "orig-123" for c in vidu.get_live_calls))
                self.assertEqual(len(vidu.create_calls), 0)
                with self.assertRaises(LiveError) as cm:
                    eng.start(request_id=f"new-{failure}", client_id="page")
                self.assertEqual(cm.exception.code, "verify_required")
                self.assertEqual(len(vidu.create_calls), 0)
                # verify 仍查原 ID，失败期间创建次数为零
                eng.verify_last()
                self.assertTrue(all(c[0] == "orig-123" for c in vidu.get_live_calls))
                self.assertEqual(len(vidu.create_calls), 0)
                if block is not None:
                    block.set()

        # 有效 ended 只解除锁定；确认后才允许一次创建
        root = self.new_root()
        write_pending(root / "cache")
        vidu = FakeVidu()
        vidu.get_live_default = lambda lid, t: (200, {"live": {
            "id": lid, "status": "ended", "billed_seconds": 4, "credits_cost": 4, "close_reason": "user_end",
        }})
        eng, _, _, _, _ = self.make(root, vidu=vidu)
        res = eng.verify_last()
        self.assertFalse(res["verify_required"])
        self.assertEqual(res["state"], "ended")
        self.assertEqual(res["live_id_checked"], "orig-123")
        self.assertTrue(all(c[0] == "orig-123" for c in vidu.get_live_calls))
        self.assertEqual(len(vidu.create_calls), 0)
        started = eng.start(request_id="new-ok", client_id="page")
        self.assertEqual(len(vidu.create_calls), 1)
        self.assertEqual(started["state"], "active")
        stopped = eng.stop("test_done", session_id=started["session_id"])
        self.assertTrue(stopped["ended"])

    def test_A1_missing_credentials_never_auto_clears(self):
        root = self.new_root()
        write_pending(root / "cache", live_id="orig-nocred", phase="active", status="on_live")
        vidu = FakeVidu()
        state = {"status": "on_live"}
        vidu.get_live_default = lambda lid, t: (200, {"live": {"id": lid, "status": state["status"]}})
        eng, _, _, _, _ = self.make(root, vidu=vidu)
        with self.assertRaises(LiveError) as cm:
            eng.start(request_id="new-nocred", client_id="page")
        self.assertEqual(cm.exception.code, "verify_required")
        self.assertEqual(len(vidu.create_calls), 0)
        self.assertEqual(len(vidu.ws_connections), 0)
        self.assertTrue(eng.verify_last()["verify_required"])
        state["status"] = "ended"
        res = eng.verify_last()
        self.assertFalse(res["verify_required"])
        self.assertEqual(res["state"], "ended")
        eng.start(request_id="new-after-ended", client_id="page")
        self.assertEqual(len(vidu.create_calls), 1)
        eng.stop("done", session_id=eng.snapshot(private=True)["session_id"])

    def test_A1_corrupt_pending_blocks(self):
        root = self.new_root()
        (root / "cache").mkdir(parents=True, exist_ok=True)
        (root / "cache" / "live_pending.json").write_text("{not json", encoding="utf-8")
        eng, vidu, _, _, _ = self.make(root)
        snap = eng.snapshot()
        self.assertEqual(snap["state"], "pending")
        self.assertTrue(snap["verify_required"])
        with self.assertRaises(LiveError):
            eng.start(request_id="r", client_id="p")
        self.assertEqual(len(vidu.create_calls), 0)
        res = eng.verify_last()
        self.assertTrue(res["verify_required"])
        self.assertIn("missing_live_id", res.get("error") or "")

    def test_A1_start_reconcile_ended_then_one_create(self):
        root = self.new_root()
        write_pending(root / "cache", live_id="orig-rec", phase="active", status="unknown")
        vidu = FakeVidu()
        vidu.get_live_default = lambda lid, t: (200, {"live": {"id": lid, "status": "ended"}})
        eng, _, _, _, _ = self.make(root, vidu=vidu)
        started = eng.start(request_id="rec-ok", client_id="page")
        self.assertEqual(len(vidu.create_calls), 1)
        self.assertEqual(started["state"], "active")
        self.assertTrue(all(c[0] == "orig-rec" for c in vidu.get_live_calls))
        eng.stop("done", session_id=started["session_id"])


class LegacyAndEvidenceTests(EngineTestBase):
    def _write_session_file(self, root, live_id="legacy-live-1", secret="legacy-secret-1", mtime=None, rtc_token="legacy-rtc-token"):
        cache = root / "cache"
        cache.mkdir(parents=True, exist_ok=True)
        raw = {
            "live": {"id": live_id, "status": "waiting", "model": "vidu-s3", "resolution": "720p"},
            "client_secret": secret,
            "managed_rtc": {"provider": "artc", "app_id": "app", "channel_id": f"ch-{live_id}", "user_id": f"u-{live_id}", "token": rtc_token},
        }
        path = cache / "latest_session.json"
        path.write_text(json.dumps(raw, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
        path.chmod(0o600)
        if mtime is not None:
            os.utime(path, (mtime, mtime))
        return path

    def _write_pending_dict(self, root, data):
        cache = root / "cache"
        cache.mkdir(parents=True, exist_ok=True)
        path = cache / "live_pending.json"
        path.write_text(json.dumps(data, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
        return path

    def test_legacy_only_session_file_is_pending_locally_no_external_then_ended_unlocks(self):
        root = self.new_root()
        self._write_session_file(root, live_id="legacy-live-1", secret="legacy-secret-1")
        self.assertFalse((root / "cache" / "live_pending.json").exists())
        vidu = FakeVidu()
        state = {"mode": "500"}
        def legacy_get_live(lid, timeout):
            if state["mode"] == "500":
                return (500, {"message": "down"})
            if state["mode"] == "missing_status":
                return (200, {"live": {"id": lid}})
            if state["mode"] == "empty":
                return (200, None)
            return (200, {"live": {"id": lid, "status": "ended", "billed_seconds": 7, "credits_cost": 7, "close_reason": "user_end"}})
        vidu.get_live_default = legacy_get_live
        eng, _, _, _, _ = self.make(root, vidu=vidu)
        # 加载服务只本地识别线索：不查询远端、不创建、不挂断
        self.assertEqual(vidu.get_live_calls, [])
        self.assertEqual(len(vidu.create_calls), 0)
        self.assertEqual(len(vidu.ws_connections), 0)
        snap = eng.snapshot()
        self.assertEqual(snap["state"], "pending")
        self.assertTrue(snap["verify_required"])
        self.assertEqual(snap["live_id"], "legacy-live-1")
        self.assertFalse(snap["active"])
        pending_path = root / "cache" / "live_pending.json"
        self.assertTrue(pending_path.exists())
        pdata = json.loads(pending_path.read_text(encoding="utf-8"))
        self.assertEqual(pdata["phase"], "legacy")
        self.assertEqual(pdata["live_id"], "legacy-live-1")
        self.assertTrue(pdata["legacy_session_file"])
        txt = pending_path.read_text(encoding="utf-8")
        self.assertNotIn("legacy-secret-1", txt)
        self.assertNotIn("legacy-rtc-token", txt)
        # 查询失败/缺字段/空体：不得放行，且始终查原 ID
        for mode in ("500", "missing_status", "empty"):
            state["mode"] = mode
            res = eng.verify_last()
            self.assertTrue(res["verify_required"], mode)
            self.assertEqual(res["live_id_checked"], "legacy-live-1")
            self.assertTrue(all(c[0] == "legacy-live-1" for c in vidu.get_live_calls))
            with self.assertRaises(LiveError) as cm:
                eng.start(request_id=f"new-{mode}", client_id="page")
            self.assertEqual(cm.exception.code, "verify_required")
            self.assertEqual(len(vidu.create_calls), 0)
            self.assertEqual(len(vidu.ws_connections), 0)
        # 明确 ended 才解锁，然后新开场正常路径
        state["mode"] = "ended"
        res = eng.verify_last()
        self.assertFalse(res["verify_required"])
        self.assertEqual(res["state"], "ended")
        self.assertEqual(res["live_id_checked"], "legacy-live-1")
        self.assertEqual(res["billed_seconds"], 7)
        started = eng.start(request_id="new-after-legacy", client_id="page")
        self.assertEqual(started["state"], "active")
        self.assertEqual(len(vidu.create_calls), 1)
        stopped = eng.stop("done", session_id=started["session_id"])
        self.assertTrue(stopped["ended"])

    def test_legacy_corrupt_or_missing_id_blocks_without_adoption(self):
        for case in ("invalid_json", "missing_id", "missing_secret"):
            with self.subTest(case=case):
                root = self.new_root()
                cache = root / "cache"
                cache.mkdir(parents=True, exist_ok=True)
                path = cache / "latest_session.json"
                if case == "invalid_json":
                    path.write_text("{not valid json", encoding="utf-8")
                elif case == "missing_id":
                    path.write_text(json.dumps({"live": {"status": "waiting"}, "client_secret": "s"}), encoding="utf-8")
                else:
                    path.write_text(json.dumps({"live": {"id": "legacy-nosecret", "status": "waiting"}}), encoding="utf-8")
                vidu = FakeVidu()
                ended = {"v": False}
                def gl(lid, t):
                    if lid == "legacy-nosecret" and ended["v"]:
                        return (200, {"live": {"id": lid, "status": "ended"}})
                    return (500, None)
                vidu.get_live_default = gl
                eng, _, _, _, _ = self.make(root, vidu=vidu)
                snap = eng.snapshot()
                self.assertEqual(snap["state"], "pending", case)
                self.assertTrue(snap["verify_required"], case)
                self.assertEqual(vidu.get_live_calls, [], "load must not call remote")
                self.assertEqual(len(vidu.create_calls), 0)
                self.assertEqual(len(vidu.ws_connections), 0)
                with self.assertRaises(LiveError) as cm:
                    eng.start(request_id=f"req-{case}", client_id="page")
                self.assertEqual(cm.exception.code, "verify_required")
                self.assertEqual(len(vidu.create_calls), 0)
                if case in ("invalid_json", "missing_id"):
                    self.assertIsNone(snap["live_id"])
                    res = eng.verify_last()
                    self.assertTrue(res["verify_required"])
                    self.assertIn("missing_live_id", res.get("error") or "")
                    self.assertEqual(vidu.get_live_calls, [], "no id -> no external query")
                    self.assertEqual(len(vidu.create_calls), 0)
                else:
                    # 缺 secret 但保留可核对 live_id：查询失败不放行，明确 ended 才放行
                    self.assertEqual(snap["live_id"], "legacy-nosecret")
                    res = eng.verify_last()
                    self.assertTrue(res["verify_required"])
                    self.assertEqual(res["live_id_checked"], "legacy-nosecret")
                    ended["v"] = True
                    res2 = eng.verify_last()
                    self.assertFalse(res2["verify_required"])
                    self.assertEqual(res2["state"], "ended")
                    started = eng.start(request_id="req-after-nosecret", client_id="page")
                    self.assertEqual(len(vidu.create_calls), 1)
                    eng.stop("done", session_id=started["session_id"])

    def test_recent_old_session_not_adopted_by_unbound_intent_crash(self):
        # 1) 旧版 pending intent 无 session_before：不能靠 mtime 在 1 秒内把旧 ID 收养
        root = self.new_root()
        self._write_session_file(root, live_id="old-live-ended", secret="old-secret", mtime=time.time() - 0.5)
        self._write_pending_dict(root, {
            "version": 1, "request_id": "new-intent", "client_id": "page", "session_id": None,
            "live_id": None, "phase": "intent", "status": "creating", "verify_required": True,
            "created_at_epoch": time.time(), "updated_at": "", "billed_seconds": None,
            "credits_cost": None, "close_reason": None, "last_error": "", "cancel_requested": False,
        })
        vidu = FakeVidu()
        vidu.get_live_default = lambda lid, t: (200, {"live": {"id": lid, "status": "ended"}})
        eng, _, _, _, _ = self.make(root, vidu=vidu)
        snap = eng.snapshot()
        self.assertEqual(snap["state"], "pending")
        self.assertTrue(snap["verify_required"])
        self.assertIsNone(snap["live_id"], "must not adopt recent old session id")
        self.assertEqual(vidu.get_live_calls, [])
        self.assertEqual(len(vidu.create_calls), 0)
        res = eng.verify_last()
        self.assertTrue(res["verify_required"])
        self.assertIn("missing_live_id", res.get("error") or "")
        self.assertEqual(vidu.get_live_calls, [], "no id -> must not query old id")
        with self.assertRaises(LiveError) as cm:
            eng.start(request_id="new-intent-2", client_id="page")
        self.assertEqual(cm.exception.code, "verify_required")
        self.assertEqual(len(vidu.create_calls), 0)

    def test_intent_with_session_before_matching_old_file_is_not_adopted(self):
        root = self.new_root()
        session_path = self._write_session_file(root, live_id="old-live-stable", secret="old-secret", mtime=time.time() - 0.4)
        st = session_path.stat()
        baseline = {
            "exists": True, "mtime_ns": int(st.st_mtime_ns), "size": int(st.st_size),
            "live_id": "old-live-stable", "readable": True, "secret_present": True,
        }
        self._write_pending_dict(root, {
            "version": 1, "request_id": "new-intent-with-baseline", "client_id": "page", "session_id": None,
            "live_id": None, "phase": "intent", "status": "creating", "verify_required": True,
            "created_at_epoch": time.time(), "updated_at": "", "billed_seconds": None,
            "credits_cost": None, "close_reason": None, "last_error": "", "cancel_requested": False,
            "session_before": baseline,
        })
        vidu = FakeVidu()
        vidu.get_live_default = lambda lid, t: (200, {"live": {"id": lid, "status": "ended"}})
        eng, _, _, _, _ = self.make(root, vidu=vidu)
        snap = eng.snapshot()
        self.assertEqual(snap["state"], "pending")
        self.assertTrue(snap["verify_required"])
        self.assertIsNone(snap["live_id"], "unchanged baseline old file must not be adopted")
        self.assertEqual(vidu.get_live_calls, [])
        with self.assertRaises(LiveError):
            eng.start(request_id="new-intent-baseline-2", client_id="page")
        self.assertEqual(len(vidu.create_calls), 0)

    def test_intent_crash_after_new_session_file_adopts_new_id_then_verify(self):
        root = self.new_root()
        old_path = self._write_session_file(root, live_id="old-live-a", secret="old-secret", mtime=time.time() - 2.0)
        st = old_path.stat()
        baseline = {
            "exists": True, "mtime_ns": int(st.st_mtime_ns), "size": int(st.st_size),
            "live_id": "old-live-a", "readable": True, "secret_present": True,
        }
        # 模拟创建已写入新 session 文件，但 live_id 尚未写回 pending 就崩溃
        new_path = self._write_session_file(root, live_id="new-live-b", secret="new-secret")
        self.assertNotEqual(old_path.stat().st_ino, 0)
        self._write_pending_dict(root, {
            "version": 1, "request_id": "crash-intent", "client_id": "page", "session_id": None,
            "live_id": None, "phase": "intent", "status": "creating", "verify_required": True,
            "created_at_epoch": time.time(), "updated_at": "", "billed_seconds": None,
            "credits_cost": None, "close_reason": None, "last_error": "", "cancel_requested": False,
            "session_before": baseline,
        })
        vidu = FakeVidu()
        queried = {"id": None, "status": "on_live"}
        def gl(lid, t):
            queried["id"] = lid
            return (200, {"live": {"id": lid, "status": queried["status"]}})
        vidu.get_live_default = gl
        eng, _, _, _, _ = self.make(root, vidu=vidu)
        # 加载只本地关联新文件 ID，不自动外呼/挂断
        self.assertEqual(vidu.get_live_calls, [])
        self.assertEqual(len(vidu.create_calls), 0)
        self.assertEqual(len(vidu.ws_connections), 0)
        snap = eng.snapshot()
        self.assertEqual(snap["state"], "pending")
        self.assertEqual(snap["live_id"], "new-live-b")
        self.assertTrue(snap["verify_required"])
        res = eng.verify_last()
        self.assertEqual(queried["id"], "new-live-b")
        self.assertTrue(res["verify_required"])
        self.assertEqual(res["live_id_checked"], "new-live-b")
        with self.assertRaises(LiveError):
            eng.start(request_id="after-crash-still-locked", client_id="page")
        self.assertEqual(len(vidu.create_calls), 0)
        queried["status"] = "ended"
        res2 = eng.verify_last()
        self.assertFalse(res2["verify_required"])
        self.assertEqual(res2["state"], "ended")
        started = eng.start(request_id="after-crash-unlocked", client_id="page")
        self.assertEqual(len(vidu.create_calls), 1)
        self.assertEqual(started["state"], "active")
        eng.stop("done", session_id=started["session_id"])

    def test_semantically_invalid_ended_pending_and_corrupt_with_session_file_never_unlock(self):
        cases = [
            ("no_live_id", {"version": 1, "request_id": "r-x", "live_id": None, "phase": "ended", "status": "ended", "verify_required": False, "client_id": "", "session_id": None, "created_at_epoch": time.time()}),
            ("no_request_or_live", {"phase": "ended", "status": "ended", "verify_required": False}),
            ("verify_required_string", {"version": 1, "request_id": "r-str", "live_id": "old-sem", "phase": "ended", "status": "ended", "verify_required": "false", "client_id": "", "session_id": None, "created_at_epoch": time.time()}),
            ("ended_status_missing_live", {"version": 1, "request_id": "", "live_id": None, "phase": "ended", "status": "ended", "verify_required": False}),
        ]
        for name, pending in cases:
            with self.subTest(case=name):
                root = self.new_root()
                self._write_pending_dict(root, pending)
                # 即使存在旧 session 文件，损坏/无效 pending 也不能借旧 ID 解锁
                self._write_session_file(root, live_id="old-sem", secret="old-secret")
                vidu = FakeVidu()
                vidu.get_live_default = lambda lid, t: (200, {"live": {"id": lid, "status": "ended"}})
                eng, _, _, _, _ = self.make(root, vidu=vidu)
                snap = eng.snapshot()
                self.assertEqual(snap["state"], "pending", name)
                self.assertTrue(snap["verify_required"], name)
                self.assertEqual(vidu.get_live_calls, [])
                with self.assertRaises(LiveError) as cm:
                    eng.start(request_id=f"r-{name}", client_id="page")
                self.assertEqual(cm.exception.code, "verify_required")
                self.assertEqual(len(vidu.create_calls), 0)
                self.assertEqual(len(vidu.ws_connections), 0)
                self.assertEqual(vidu.get_live_calls, [], "invalid record: start must not auto-query/unlock")
                res = eng.verify_last()
                if name in ("no_live_id", "no_request_or_live", "ended_status_missing_live"):
                    self.assertTrue(res["verify_required"])
                    self.assertEqual(vidu.get_live_calls, [])
                    self.assertEqual(len(vidu.create_calls), 0)
                else:
                    # 有可核对 live_id 的语义无效记录：start 不自动放行，只有显式 verify 原 ID 得到 ended 才解锁
                    self.assertEqual(res["live_id_checked"], "old-sem")
                    self.assertFalse(res["verify_required"])
                    started = eng.start(request_id=f"r-{name}-after", client_id="page")
                    self.assertEqual(len(vidu.create_calls), 1)
                    eng.stop("done", session_id=started["session_id"])

    def test_corrupt_pending_with_old_session_file_does_not_adopt(self):
        root = self.new_root()
        cache = root / "cache"
        cache.mkdir(parents=True, exist_ok=True)
        (cache / "live_pending.json").write_text("{broken", encoding="utf-8")
        self._write_session_file(root, live_id="old-corrupt-live", secret="old-secret")
        vidu = FakeVidu()
        vidu.get_live_default = lambda lid, t: (200, {"live": {"id": lid, "status": "ended"}})
        eng, _, _, _, _ = self.make(root, vidu=vidu)
        snap = eng.snapshot()
        self.assertEqual(snap["state"], "pending")
        self.assertIsNone(snap["live_id"])
        self.assertEqual(vidu.get_live_calls, [])
        with self.assertRaises(LiveError):
            eng.start(request_id="after-corrupt", client_id="page")
        res = eng.verify_last()
        self.assertTrue(res["verify_required"])
        self.assertEqual(vidu.get_live_calls, [])
        self.assertEqual(len(vidu.create_calls), 0)


class A2Tests(EngineTestBase):
    def assert_no_session_threads(self):
        self.assertEqual(thread_names(), [])

    def test_A2_missing_rtc_cleans_up_keeps_verifiable_identity(self):
        root = self.new_root()
        vidu = FakeVidu()
        vidu.create_response_override = {
            "live": {"id": "live-nortc", "status": "waiting", "model": "vidu-s3"},
            "client_secret": "secret-nortc",
            "managed_rtc": {},
        }
        eng, _, _, _, _ = self.make(root, vidu=vidu)
        with self.assertRaises(LiveError) as cm:
            eng.start(request_id="req-rtc", client_id="page")
        self.assertEqual(cm.exception.code, "create_missing_rtc")
        self.assertEqual(len(vidu.create_calls), 1)
        self.assertEqual(eng.snapshot()["live_id"], "live-nortc")
        self.assertEqual(eng.snapshot()["state"], "ended")
        self.assertFalse(eng.snapshot()["verify_required"])
        self.assertTrue(any(f["frame"].get("type") == 5 and f["live_id"] == "live-nortc" for f in vidu.frames))
        self.assert_no_session_threads()
        pending_txt = (root / "cache" / "live_pending.json").read_text(encoding="utf-8")
        self.assertIn("live-nortc", pending_txt)
        self.assertNotIn("secret-nortc", pending_txt)
        # 已清理并 ended，允许下一次明确的新 request_id
        vidu.create_response_override = None
        started = eng.start(request_id="req-after-rtc", client_id="page")
        self.assertEqual(len(vidu.create_calls), 2)
        eng.stop("done", session_id=started["session_id"])

    def test_A2_missing_secret_keeps_identity_pending_verify(self):
        root = self.new_root()
        vidu = FakeVidu()
        vidu.create_response_override = {
            "live": {"id": "live-nosecret", "status": "waiting", "model": "vidu-s3"},
            "managed_rtc": {"provider": "artc", "token": "rtc-token-x", "user_id": "u", "channel_id": "c"},
        }
        vidu.set_live_status("live-nosecret", "on_live")
        eng, _, _, _, _ = self.make(root, vidu=vidu)
        with self.assertRaises(LiveError) as cm:
            eng.start(request_id="req-ns", client_id="page")
        self.assertEqual(cm.exception.code, "create_incomplete")
        self.assertEqual(len(vidu.create_calls), 1)
        self.assertEqual(eng.snapshot()["state"], "pending")
        self.assertTrue(eng.snapshot()["verify_required"])
        self.assertEqual(eng.snapshot()["live_id"], "live-nosecret")
        self.assert_no_session_threads()
        with self.assertRaises(LiveError) as cm2:
            eng.start(request_id="req-ns-2", client_id="page")
        self.assertEqual(cm2.exception.code, "verify_required")
        self.assertEqual(len(vidu.create_calls), 1)
        vidu.set_live_status("live-nosecret", "ended", billed_seconds=2, credits_cost=2)
        res = eng.verify_last()
        self.assertFalse(res["verify_required"])
        self.assertEqual(res["state"], "ended")
        vidu.create_response_override = None
        eng.start(request_id="req-ns-3", client_id="page")
        self.assertEqual(len(vidu.create_calls), 2)
        eng.stop("done", session_id=eng.snapshot(private=True)["session_id"])

    def test_A2_ack_false_and_ack_missing_cleanup_no_orphan_threads(self):
        for mode in ("ack_false", "ack_missing", "connect_error"):
            with self.subTest(mode=mode):
                root = self.new_root()
                vidu = FakeVidu()

                def behavior(idx, live_id, conn_id, _mode=mode):
                    if _mode == "ack_false" and idx == 0:
                        return {"ack_false": True}
                    if _mode == "ack_missing" and idx == 0:
                        return {"ack": False}
                    return {"ack": True}

                vidu.ws_behavior = behavior
                if mode == "connect_error":
                    vidu.ws_connect_error = ConnectionRefusedError("refused")
                eng, _, _, _, _ = self.make(root, vidu=vidu, ack_timeout_seconds=0.12, stop_confirm_seconds=0.3)
                with self.assertRaises(LiveError) as cm:
                    eng.start(request_id=f"req-{mode}", client_id="page")
                self.assertEqual(cm.exception.code, "connect_failed")
                self.assertEqual(len(vidu.create_calls), 1)
                self.assertTrue(eng.snapshot()["live_id"])
                self.assertEqual(eng.snapshot()["state"], "ended")
                self.assertFalse(eng.snapshot()["verify_required"])
                self.assert_no_session_threads()
                self.assertTrue(any(f["frame"].get("type") == 5 for f in vidu.frames))
                self.assertTrue(all(ws.closed for ws in vidu.ws_connections))

    def test_A2_lost_start_response_idempotent_and_refresh_blocks_second_create(self):
        root = self.new_root()
        vidu = FakeVidu()
        eng, _, _, _, _ = self.make(root, vidu=vidu)
        first = eng.start(request_id="req-browser-lost", client_id="page-A")
        lid = first["live_id"]
        sid = first["session_id"]
        again = eng.start(request_id="req-browser-lost", client_id="page-A")
        self.assertTrue(again.get("idempotent"))
        self.assertEqual(again["live_id"], lid)
        self.assertEqual(again["session_id"], sid)
        self.assertEqual(len(vidu.create_calls), 1)
        # 刷新后新引擎加载同一仓库外记录：不能直接再创建
        eng2, _, _, _, _ = self.make(root, vidu=vidu)
        self.assertEqual(eng2.snapshot()["state"], "pending")
        self.assertTrue(eng2.snapshot()["verify_required"])
        with self.assertRaises(LiveError) as cm:
            eng2.start(request_id="req-refresh-new", client_id="page-B")
        self.assertEqual(cm.exception.code, "verify_required")
        self.assertEqual(len(vidu.create_calls), 1)
        # 重复已结束 request_id 也不创建新场
        stop_first = eng.stop("test", session_id=sid)
        self.assertTrue(stop_first["ended"])
        vidu.set_live_status(lid, "ended")
        self.assertFalse(eng2.verify_last()["verify_required"])
        with self.assertRaises(LiveError) as cm2:
            eng2.start(request_id="req-browser-lost", client_id="page-B")
        self.assertEqual(cm2.exception.code, "duplicate_request_id")
        self.assertEqual(len(vidu.create_calls), 1)

    def test_A2_systemexit_create_is_caught_and_keeps_pending(self):
        root = self.new_root()
        vidu = FakeVidu()
        vidu.create_exception = SystemExit("provider fatal")
        eng, _, _, _, _ = self.make(root, vidu=vidu)
        with self.assertRaises(LiveError) as cm:
            eng.start(request_id="req-sysexit", client_id="page")
        self.assertEqual(cm.exception.code, "create_failed")
        self.assertEqual(len(vidu.create_calls), 1)
        snap = eng.snapshot()
        self.assertEqual(snap["state"], "pending")
        self.assertTrue(snap["verify_required"])
        self.assertIsNone(snap["live_id"])
        self.assert_no_session_threads()
        with self.assertRaises(LiveError) as cm2:
            eng.start(request_id="req-sysexit-2", client_id="page")
        self.assertEqual(cm2.exception.code, "verify_required")
        self.assertEqual(len(vidu.create_calls), 1)

    def test_A2_credentials_stay_out_of_repo_public_status_and_logs(self):
        root = self.new_root()
        vidu = FakeVidu()
        eng, _, _, _, _ = self.make(root, vidu=vidu)
        started = eng.start(request_id="req-cred", client_id="page")
        sid = started["session_id"]
        lid = started["live_id"]
        self.assertIn("managed_rtc", started)
        public = eng.snapshot()
        private = eng.snapshot(private=True, include_rtc=True)
        for key in ("managed_rtc", "last_turn", "tts_voice", "model", "tts_model", "session_id", "history_len"):
            self.assertNotIn(key, public)
        self.assertIn("managed_rtc", private)
        session_file = root / "cache" / "latest_session.json"
        self.assertEqual(session_file.stat().st_mode & 0o777, 0o600)
        pending_txt = (root / "cache" / "live_pending.json").read_text(encoding="utf-8")
        log_txt = (root / "rec" / "live_mvp.jsonl").read_text(encoding="utf-8")
        session_txt = session_file.read_text(encoding="utf-8")
        self.assertIn("secret-" + lid, session_txt)
        self.assertIn("rtc-token-" + lid, session_txt)
        for secret in ("secret-" + lid, "rtc-token-" + lid):
            self.assertNotIn(secret, pending_txt)
            self.assertNotIn(secret, log_txt)
            self.assertNotIn(secret, json.dumps(public))
        redacted = (root / "rec" / "live_session_redacted.json").read_text(encoding="utf-8")
        self.assertNotIn("secret-" + lid, redacted)
        self.assertNotIn("rtc-token-" + lid, redacted)
        eng.stop("test", session_id=sid)


class B1Tests(EngineTestBase):
    def test_B1_heartbeat_is_local_bound_and_stale_page_cannot_extend_lease(self):
        root = self.new_root()
        eng, vidu, _, _, _ = self.make(root)
        started = eng.start(request_id="req-hb", client_id="page-A")
        sid = started["session_id"]
        calls_before = len(vidu.get_live_calls)
        hb1 = eng.heartbeat(session_id=sid, client_id="page-A")
        self.assertTrue(hb1["lease_updated"])
        self.assertFalse(hb1["stale"])
        calls_before = len(vidu.get_live_calls)
        last_hb = eng._session.last_heartbeat
        time.sleep(0.02)
        stale = eng.heartbeat(session_id="old-session", client_id="old-page")
        self.assertFalse(stale["lease_updated"])
        self.assertTrue(stale["stale"])
        self.assertEqual(eng._session.last_heartbeat, last_hb)
        miss = eng.heartbeat()
        self.assertFalse(miss["lease_updated"])
        self.assertTrue(miss["stale"])
        self.assertEqual(eng._session.last_heartbeat, last_hb)
        eng.snapshot()
        eng.heartbeat(session_id=sid, client_id="page-A")
        self.assertEqual(len(vidu.get_live_calls), calls_before)
        eng.stop("test", session_id=sid)

    def test_B1_blocking_query_does_not_block_emergency_stop(self):
        root = self.new_root()
        eng, vidu, _, _, _ = self.make(root, stop_confirm_seconds=0.15, stop_wait_seconds=1.0)
        started = eng.start(request_id="req-block", client_id="page")
        sid = started["session_id"]
        block = threading.Event()
        vidu.get_live_block = block
        result_box = {}
        t0 = time.monotonic()
        th = threading.Thread(target=lambda: result_box.setdefault("res", eng.stop("emergency", session_id=sid)), daemon=True)
        th.start()
        # 短锁内立即撤销：不等远端查账
        self.assertTrue(wait_until(lambda: eng.snapshot()["state"] in ("stopping", "pending", "ended"), 0.4, 0.005))
        snapshot_during = eng.snapshot()
        self.assertFalse(snapshot_during["active"])
        # 停止中拒绝新回合与开新场
        with self.assertRaises(LiveError):
            eng.turn({"kind": "normal", "events": [{"speaker": "a", "text": "x"}]}, {}, session_id=sid, request_id="x", turn_id="x")
        with self.assertRaises(LiveError):
            eng.start(request_id="new-while-stopping", client_id="page")
        th.join(timeout=1.2)
        elapsed = time.monotonic() - t0
        self.assertFalse(th.is_alive())
        self.assertLess(elapsed, 1.0)
        res = result_box.get("res") or {}
        self.assertTrue(res.get("verify_required"))
        self.assertEqual(res.get("status"), "unknown")
        self.assertTrue(any(f["frame"].get("type") == 5 for f in vidu.frames))
        self.assertTrue(all(ws.closed for ws in vidu.ws_connections))
        block.set()
        # 未确认始终可核查，释放阻塞后按原 ID 查到 ended 才解锁
        vidu.set_live_status(started["live_id"], "ended", billed_seconds=6, credits_cost=6)
        verified = eng.verify_last()
        self.assertFalse(verified["verify_required"])
        self.assertEqual(verified["state"], "ended")

    def test_B1_concurrent_stop_and_repeat_are_idempotent(self):
        root = self.new_root()
        eng, vidu, _, _, _ = self.make(root)
        started = eng.start(request_id="req-stop", client_id="page")
        sid = started["session_id"]
        with concurrent.futures.ThreadPoolExecutor(max_workers=5) as ex:
            futs = [ex.submit(eng.stop, "manual", session_id=sid) for _ in range(5)]
            results = [f.result(timeout=2) for f in futs]
        self.assertEqual(sum(1 for r in results if r.get("ended")), 5)
        self.assertEqual(sum(1 for f in vidu.frames if f["frame"].get("type") == 5), 1)
        self.assertEqual(len(vidu.get_live_calls), 1)
        again = eng.stop("manual", session_id=sid)
        self.assertTrue(again["ended"])
        self.assertTrue(again.get("idempotent"))
        self.assertEqual(sum(1 for f in vidu.frames if f["frame"].get("type") == 5), 1)
        self.assertEqual(len(vidu.get_live_calls), 1)

    def test_B1_default_no_audience_activity_until_manual_stop(self):
        now = 100.0
        eng, vidu, _, _, _ = self.make(
            clock_fn=lambda: now, max_session_seconds=None, heartbeat_timeout_seconds=None,
        )
        started = eng.start(request_id="no-duration-limit", client_id="page")
        sid = started["session_id"]
        self.assertEqual(eng.snapshot()["max_session_seconds"], 0)
        self.assertEqual(eng.snapshot()["heartbeat_timeout_s"], 60)
        # 30 分钟只有页面心跳，无弹幕、语音和待机动作。
        for _ in range(360):
            now += 5
            self.assertTrue(eng.heartbeat(sid, "page")["lease_updated"])
        self.assertFalse(wait_until(lambda: not eng.snapshot()["active"], 0.1))
        self.assertEqual(vidu.get_live_calls, [])
        self.assertTrue(eng.stop("manual", session_id=sid)["ended"])
        self.assertEqual(sum(f["frame"].get("type") == 5 for f in vidu.frames), 1)

    def test_B1_unlimited_still_stops_on_lost_heartbeat(self):
        now = 100.0
        with patch.dict(os.environ, {"VIDU_MAX_SESSION_SECONDS": "0"}):
            eng, vidu, _, _, _ = self.make(
                clock_fn=lambda: now, max_session_seconds=None, heartbeat_timeout_seconds=None,
            )
        self.assertEqual(eng.snapshot()["max_session_seconds"], 0)
        started = eng.start(request_id="lost-heartbeat", client_id="page")
        now += 60
        self.assertFalse(wait_until(lambda: not eng.snapshot()["active"], 0.1))
        now += 1
        self.assertTrue(wait_until(lambda: eng.snapshot()["state"] == "ended"))
        self.assertEqual(sum(f["frame"].get("type") == 5 for f in vidu.frames), 1)
        self.assertEqual(vidu.get_live_calls[0][0], started["live_id"])

    def test_B1_watchdog_max_duration_fires_without_blocking_on_query(self):
        root = self.new_root()
        eng, vidu, _, _, _ = self.make(root, max_session_seconds=0.25, stop_margin_seconds=0.05, watchdog_interval=0.01, stop_confirm_seconds=0.15)
        started = eng.start(request_id="req-max", client_id="page")
        sid = started["session_id"]
        block = threading.Event()
        vidu.get_live_block = block
        self.assertTrue(wait_until(lambda: any(f["frame"].get("type") == 5 for f in vidu.frames), 1.2, 0.01))
        self.assertTrue(wait_until(lambda: eng.snapshot()["state"] in ("pending", "ended", "stopping"), 1.0, 0.01))
        # 看门狗不等待远端查账锁；主线程仍能立即读快照
        t0 = time.monotonic()
        snap = eng.snapshot()
        self.assertLess(time.monotonic() - t0, 0.1)
        self.assertFalse(snap["active"])
        block.set()
        vidu.set_live_status(started["live_id"], "ended")
        self.assertTrue(wait_until(lambda: eng.snapshot()["state"] in ("ended", "pending"), 1.0, 0.01))
        if eng.snapshot()["state"] == "pending":
            eng.verify_last()
        self.assertEqual(eng.snapshot()["state"], "ended")

    def test_B1_watchdog_heartbeat_timeout_triggers_stop_and_stays_verifiable(self):
        root = self.new_root()
        eng, vidu, _, _, _ = self.make(root, heartbeat_timeout_seconds=0.15, watchdog_interval=0.01, stop_confirm_seconds=0.12, stop_wait_seconds=1.0)
        started = eng.start(request_id="req-hbto", client_id="page")
        block = threading.Event()
        vidu.get_live_block = block
        self.assertTrue(wait_until(lambda: any(f["frame"].get("type") == 5 for f in vidu.frames), 1.2, 0.01))
        self.assertTrue(wait_until(lambda: eng.snapshot()["state"] == "pending", 1.0, 0.01))
        self.assertTrue(eng.snapshot()["verify_required"])
        block.set()
        vidu.set_live_status(started["live_id"], "ended")
        self.assertFalse(eng.verify_last()["verify_required"])
        self.assertEqual(eng.snapshot()["state"], "ended")

    def test_B1_stop_during_starting_cancels_late_creation_cleanup(self):
        root = self.new_root()
        vidu = FakeVidu()
        block = threading.Event()
        vidu.create_block = block
        eng, _, _, _, _ = self.make(root, vidu=vidu, stop_wait_seconds=1.2)
        box = {}

        def _start():
            try:
                box["res"] = eng.start(request_id="req-slowcreate", client_id="page")
            except BaseException as e:  # noqa: BLE001
                box["exc"] = e

        th = threading.Thread(target=_start, daemon=True)
        th.start()
        self.assertTrue(vidu.create_entered.wait(1.0))
        t0 = time.monotonic()
        stop_res = eng.stop("cancel_click", target_request_id="req-slowcreate")
        self.assertLess(time.monotonic() - t0, 0.5)
        self.assertTrue(stop_res.get("cancel_requested"))
        self.assertEqual(stop_res.get("state"), "starting")
        # 错误的旧停止目标不能取消当前连接
        stale = eng.stop("old_beacon", target_request_id="old-request")
        self.assertTrue(stale.get("stale"))
        block.set()
        th.join(timeout=2.0)
        self.assertFalse(th.is_alive())
        self.assertIsInstance(box.get("exc"), LiveError)
        self.assertEqual(box["exc"].code, "start_cancelled")
        self.assertEqual(len(vidu.create_calls), 1)
        self.assertTrue(any(f["frame"].get("type") == 5 for f in vidu.frames))
        self.assertTrue(wait_until(lambda: eng.snapshot()["state"] == "ended", 1.0, 0.01))
        self.assertEqual(thread_names(), [])

    def test_B1_stale_stop_during_starting_does_not_cancel(self):
        root = self.new_root()
        vidu = FakeVidu()
        block = threading.Event()
        vidu.create_block = block
        eng, _, _, _, _ = self.make(root, vidu=vidu)
        box = {}
        th = threading.Thread(target=lambda: box.setdefault("res", eng.start(request_id="req-good", client_id="page")), daemon=True)
        th.start()
        self.assertTrue(vidu.create_entered.wait(1.0))
        stale = eng.stop("old", target_request_id="other-request")
        self.assertTrue(stale.get("stale"))
        block.set()
        th.join(timeout=2.0)
        res = box.get("res") or {}
        self.assertEqual(res.get("state"), "active")
        self.assertEqual(len(vidu.create_calls), 1)
        eng.stop("done", session_id=res["session_id"])


class B2BackendTests(EngineTestBase):
    def test_B2_remote_type6_cleans_up_and_marks_ended(self):
        root = self.new_root()
        eng, vidu, _, _, _ = self.make(root)
        started = eng.start(request_id="req-t6", client_id="page")
        sid = started["session_id"]
        lid = started["live_id"]
        vidu.push_type6(lid)
        self.assertTrue(wait_until(lambda: eng.snapshot()["state"] == "ended", 1.5, 0.01))
        self.assertFalse(eng.snapshot()["verify_required"])
        self.assertFalse(eng.snapshot()["active"])
        self.assertFalse(eng.snapshot()["state"] == "active")
        with self.assertRaises(LiveError):
            eng.turn({"kind": "normal", "events": [{"speaker": "a", "text": "x"}]}, {}, session_id=sid, request_id="r", turn_id="t")
        self.assertTrue(wait_until(lambda: not [t for t in threading.enumerate() if t.name.startswith("vidu-recv-")], 0.5, 0.01))

    def test_B2_remote_type6_query_failure_requires_verify_until_ended(self):
        root = self.new_root()
        eng, vidu, _, _, _ = self.make(root)
        started = eng.start(request_id="req-t6f", client_id="page")
        lid = started["live_id"]
        vidu.get_live_default = lambda lid_, t: (500, {"message": "down"})
        vidu.push_type6(lid)
        self.assertTrue(wait_until(lambda: eng.snapshot()["state"] == "pending", 1.5, 0.01))
        self.assertTrue(eng.snapshot()["verify_required"])
        res = eng.verify_last()
        self.assertTrue(res["verify_required"])
        self.assertEqual(res["live_id_checked"], lid)
        vidu.get_live_default = lambda lid_, t: (200, {"live": {"id": lid_, "status": "ended"}})
        res2 = eng.verify_last()
        self.assertFalse(res2["verify_required"])
        self.assertEqual(eng.snapshot()["state"], "ended")

    def test_B2_ws_error_cleans_up_via_unified_terminate(self):
        root = self.new_root()
        eng, vidu, _, _, _ = self.make(root)
        started = eng.start(request_id="req-wserr", client_id="page")
        lid = started["live_id"]
        ws = vidu.active_ws(lid)
        ws.force_recv_error(RuntimeError("socket broke"))
        self.assertTrue(wait_until(lambda: eng.snapshot()["state"] == "ended", 1.5, 0.01))
        self.assertFalse(eng.snapshot()["verify_required"])
        self.assertTrue(any(f["frame"].get("type") == 5 and f["live_id"] == lid for f in vidu.frames))
        self.assertTrue(wait_until(lambda: not thread_names(), 0.5, 0.01))

    def test_ws_error_persists_diagnostics_and_proxy_bypass(self):
        root = self.new_root()
        with patch.dict(os.environ, {"HTTPS_PROXY": "http://127.0.0.1:7897"}, clear=False):
            exclude_proxy_env()
            eng, vidu, _, _, _ = self.make(root)
            started = eng.start(request_id="req-wsdiag", client_id="page")
            sid = started["session_id"]
            lid = started["live_id"]
            r = eng.interrupt(session_id=sid, turn_id="diag-turn", reason="diag")
            self.assertTrue(r["type7_sent"])
            ws = vidu.active_ws(lid)
            ws.force_recv_error(websocket.WebSocketConnectionClosedException("Connection to remote host was lost."))
            self.assertTrue(wait_until(lambda: eng.snapshot()["state"] == "ended", 1.5, 0.01))
        rows = [json.loads(line) for line in (root / "rec" / "live_mvp.jsonl").read_text(encoding="utf-8").splitlines()]
        failure = next(row for row in rows if row.get("event") == "ws_failure")
        diag = failure["diag"]
        self.assertTrue(diag["network"]["proxy_bypass"])
        self.assertEqual(diag["last_send_kind"], "json:type7")
        self.assertEqual(diag["send_json_count"], 1)
        self.assertEqual(diag["last_recv_type"], "conn_init_ack")
        self.assertEqual(diag["exception_type"], "WebSocketConnectionClosedException")
        self.assertTrue(any(e.get("send") == "json:type7" for e in diag["ws_events"]))
        self.assertIsInstance(failure["diag"]["last_send_wall_ms"], int)
        ws_rows = [row for row in rows if row.get("event") == "ws_diag"]
        self.assertTrue(ws_rows and ws_rows[-1]["phase"] == "ws_error")
        folders = list((root / "rec" / "场次").glob(f"*-{sid}"))
        self.assertEqual(len(folders), 1)
        archived = json.loads((folders[0] / "ws_diag.json").read_text(encoding="utf-8"))
        self.assertEqual(archived["exception_type"], "WebSocketConnectionClosedException")
        archived_meta = json.loads((folders[0] / "session.json").read_text(encoding="utf-8"))
        self.assertIn("WebSocketConnectionClosedException", archived_meta["ws_error"])
        self.assertTrue(archived_meta["network"]["proxy_bypass"])

    def test_normal_turn_send_receive_stop_and_history(self):
        root = self.new_root()
        eng, vidu, llm, tts, _ = self.make(root)
        started = eng.start(request_id="req-normal", client_id="page")
        sid = started["session_id"]
        lid = started["live_id"]
        res = eng.turn(
            {"kind": "paid", "reason": "付费优先（内部权重 100；不进入台词金额）", "events": [{"speaker": "可乐", "text": "点首歌", "kind": "paid"}]},
            {"mainline": "主线", "paidRules": "付费规则"},
            session_id=sid, request_id="turn-req-1", turn_id="turn-1",
        )
        self.assertTrue(res["ok"], res)
        self.assertEqual(res["session_id"], sid)
        self.assertEqual(res["status"], "playing")
        self.assertFalse(res["song"])
        self.assertFalse(res["song_available"])
        # 金额/内部理由不进入模型输入
        user_msg = llm.calls[0][-1]["content"]
        self.assertNotIn("内部权重 100", user_msg)
        self.assertNotIn("30块", user_msg)
        # 系统提示明确曲库关闭，不承诺播放
        system_msg = llm.calls[0][0]["content"]
        self.assertIn("song_available=false", system_msg)
        self.assertIn("不要承诺", system_msg)
        self.assertTrue(wait_until(lambda: vidu.binary_frames and eng.snapshot(private=True)["turns"] == 1, 1.0, 0.01))
        frames = [f["frame"] for f in vidu.frames if f["live_id"] == lid]
        self.assertEqual([f.get("type") for f in frames[:3]], [1, 9, 10])
        self.assertTrue(all(f["live_id"] == lid for f in vidu.frames))
        snap = eng.snapshot(private=True)
        self.assertEqual(snap["history_len"], 2)
        self.assertEqual(snap["last_turn"]["status"], "sent")
        log_txt = (root / "rec" / "live_mvp.jsonl").read_text(encoding="utf-8")
        self.assertNotIn("内部权重 100", log_txt)
        stop_res = eng.stop("done", session_id=sid)
        self.assertTrue(stop_res["ended"])
        self.assertFalse(eng.snapshot()["verify_required"])

    def test_turn_wait_timeout_cancels_without_history_or_send(self):
        root = self.new_root()
        llm = FakeLLM()
        block = threading.Event()
        entered = threading.Event()

        def on_chat(fake, messages):
            if "BLOCK-TIMEOUT" in messages[-1]["content"]:
                entered.set()
                block.wait(2.0)

        llm.on_chat = on_chat
        eng, vidu, _, tts, _ = self.make(root, llm=llm, turn_wait_seconds=0.12)
        started = eng.start(request_id="req-to", client_id="page")
        sid = started["session_id"]
        res = eng.turn(
            {"kind": "normal", "events": [{"speaker": "a", "text": "BLOCK-TIMEOUT"}]}, {},
            session_id=sid, request_id="req-timeout", turn_id="t-timeout", wait_timeout_s=0.12,
        )
        self.assertFalse(res["ok"])
        self.assertEqual(res["status"], "timeout")
        self.assertTrue(entered.is_set())
        block.set()
        self.assertTrue(wait_until(lambda: eng._session is not None and eng._session.active_ctx is None, 1.0, 0.01))
        self.assertEqual(eng.snapshot(private=True)["turns"], 0)
        self.assertEqual(eng.snapshot(private=True)["history_len"], 0)
        self.assertFalse(any(f["frame"].get("type") in (9, 10) for f in vidu.frames))
        self.assertEqual(len(tts.calls), 0)
        eng.stop("done", session_id=sid)

    def test_strict_reply_validation_retry_rejects_bad_json_and_song_type(self):
        root = self.new_root()
        llm = FakeLLM()
        eng, vidu, _, tts, _ = self.make(root, llm=llm)
        started = eng.start(request_id="req-strict", client_id="page")
        sid = started["session_id"]
        # 第一次坏 JSON（裸文本）重试一次 → 第二次严格对象成功
        llm.responses = [
            (200, {"choices": [{"message": {"content": "这不是 JSON"}}]}),
            (200, {"choices": [{"message": {"content": json.dumps({"say": "重试成功", "action": "unknown_action", "emotion": "weird", "song": False})}}]}),
        ]
        res = eng.turn({"kind": "normal", "events": [{"speaker": "a", "text": "hi"}]}, {}, session_id=sid, request_id="req-v1", turn_id="t-v1")
        self.assertTrue(res["ok"], res)
        self.assertEqual(res["say"], "重试成功")
        self.assertEqual(res["action_key"], "none")
        self.assertTrue(res["validation_warnings"]["action_sanitized"])
        self.assertTrue(wait_until(lambda: eng.snapshot(private=True)["turns"] == 1, 1.0, 0.01))
        self.assertEqual(len(llm.calls), 2)
        frames = [f["frame"] for f in vidu.frames if f["frame"].get("type") == 9]
        self.assertEqual(frames, [])  # 无效动作不得补发 type 9
        # 非布尔 song 被拒绝：不送 TTS，不发货
        tts_before = len(tts.calls)
        frames_before = len(vidu.frames)
        llm.responses = [
            (200, {"choices": [{"message": {"content": json.dumps({"say": "坏 song", "action": "wave", "emotion": "happy", "song": "false"})}}]}),
            (200, {"choices": [{"message": {"content": json.dumps({"say": "仍坏", "action": "wave", "emotion": "happy", "song": 1})}}]}),
        ]
        res2 = eng.turn({"kind": "normal", "events": [{"speaker": "a", "text": "hi2"}]}, {}, session_id=sid, request_id="req-v2", turn_id="t-v2")
        self.assertFalse(res2["ok"])
        self.assertEqual(res2["status"], "llm_failed")
        self.assertEqual(len(tts.calls), tts_before)
        self.assertEqual(len(vidu.frames), frames_before)
        self.assertEqual(eng.snapshot(private=True)["turns"], 1)
        # 非对象 JSON 也拒绝且不重试 401
        llm.responses = [(401, {"error": "auth"})]
        res3 = eng.turn({"kind": "normal", "events": [{"speaker": "a", "text": "hi3"}]}, {}, session_id=sid, request_id="req-v3", turn_id="t-v3")
        self.assertFalse(res3["ok"])
        self.assertIn("非重试", res3["error"])
        eng.stop("done", session_id=sid)

    def test_plain_text_fallback_after_json_retry_is_clean_say(self):
        root = self.new_root()
        llm = FakeLLM()
        eng, vidu, _, tts, _ = self.make(root, llm=llm)
        started = eng.start(request_id="req-fallback", client_id="page")
        sid = started["session_id"]
        llm.responses = [
            (200, {"choices": [{"message": {"content": "这不是 JSON"}}]}),
            (200, {"choices": [{"message": {"content": "好吧，我用大白话回答你：主播叫小满。"}}]}),
        ]
        res = eng.turn(
            {"kind": "voice", "events": [{"speaker": "主人", "text": "主播你叫什么？", "kind": "voice"}]}, {},
            session_id=sid, request_id="req-fallback-t", turn_id="t-fallback",
        )
        self.assertTrue(res["ok"], res)
        self.assertEqual(res["say"], "好吧，我用大白话回答你：主播叫小满。")
        self.assertEqual(res["action_key"], "none")
        self.assertEqual(res["emotion"], "neutral")
        self.assertFalse(any(f["frame"].get("type") == 9 for f in vidu.frames))
        self.assertIn("fallback", (root / "rec" / "live_mvp.jsonl").read_text(encoding="utf-8"))
        eng.stop("done", session_id=sid)

    def test_streaming_tts_sends_action_first_and_synthesizes_sentences(self):
        root = self.new_root()
        llm = FakeLLM(reply={"say": "第一句话说得比较长一些，这样首句就会单独成为一段来先合成播放。第二句话也说得比较长一些，留给后面的流式分段继续合成。", "action": "none", "emotion": "happy", "song": False, "action_decision": "execute", "motion": "右手轻轻挥动"})
        tts = FakeTTS(pcm_bytes=4800)
        eng, vidu, _, _, _ = self.make(root, llm=llm, tts=tts, streaming_tts=True)
        started = eng.start(request_id="req-stream", client_id="page")
        sid = started["session_id"]
        res = eng.turn(
            {"kind": "normal", "events": [{"speaker": "甲", "text": "给我挥挥手", "kind": "normal"}]}, {},
            session_id=sid, request_id="req-stream-t", turn_id="t-stream",
        )
        self.assertTrue(res["ok"], res)
        self.assertTrue(res.get("streaming_tts"))
        self.assertEqual(res["segments"], 2)
        self.assertEqual(res["action"], "右手轻轻挥动")
        self.assertTrue(wait_until(lambda: eng.snapshot(private=True)["turns"] == 1, 2.0, 0.01))
        self.assertEqual(len(tts.calls), 2, "first sentence + rest sentence")
        pb = eng.playback_state(session_id=sid, client_id="page")
        self.assertTrue(pb["ok"])
        self.assertIsNone(pb["current"])
        self.assertEqual(pb["last"]["turn_id"], res["turn_id"])
        self.assertIn(pb["last"]["status"], ("sent", "interrupted_after_send"))
        frames = [f["frame"] for f in vidu.frames if f["live_id"] == started["live_id"]]
        types = [f.get("type") for f in frames]
        self.assertIn(9, types)
        action_idx = next(i for i, f in enumerate(frames) if f.get("type") == 9)
        self.assertEqual(frames[action_idx]["payload"]["text_msg"]["content"], "右手轻轻挥动")
        # 首句播放日志/历史正常，playback_end 标记 streaming_tts
        log_txt = (root / "rec" / "live_mvp.jsonl").read_text(encoding="utf-8")
        self.assertIn('"streaming_tts": true', log_txt)
        self.assertIn('"event": "playback_end"', log_txt)
        eng.stop("done", session_id=sid)

    def _timed_action(self, config, *, streaming=True, size=19200, hook=None, reply=None, focus=None, tts=None):
        reply = reply or dict(say="好，我挥挥手！", action_decision="execute", action="wave")
        eng, vidu, llm, tts, _ = self.make(llm=FakeLLM(reply=reply), tts=tts or FakeTTS(pcm_bytes=size),
                                        streaming_tts=streaming, thinking_action=False,
                                        # 节拍测试会瞬间推进超过 10 秒的虚拟时钟，沿用正常会话的保护值。
                                        # 短心跳与时长上限由独立的看门狗用例覆盖。
                                        heartbeat_timeout_seconds=60.0, max_session_seconds=0.0,
                                        pcm_chunk_interval=0.1, pcm_chunk_bytes=4800, pcm_tail_chunks=0)
        sid = eng.start(request_id="s", client_id="page")["session_id"]
        now = eng._clock()
        returned = threading.Event()
        trace = []

        def sleep(dt):
            nonlocal now
            now += dt

        def record(kind):
            if kind == "pcm" and not returned.wait(1):
                raise TimeoutError("turn response missing")
            trace.append((kind, now))
            if hook:
                hook(kind, eng, sid, trace)

        eng._clock = lambda: now
        eng._sleep = sleep
        vidu.on_ws_send_json = lambda ws, msg: record(msg["type"])
        vidu.on_ws_send_binary = lambda ws, data: record("pcm")
        res = eng.turn(focus or dict(kind="normal", events=[dict(speaker="甲", text="打个招呼")]),
                       config, session_id=sid, request_id="req", turn_id="t")
        returned.set()
        self.assertEqual(len(llm.calls), 1)
        self.assertEqual("followup" in llm.calls[0][0]["content"], streaming and config.get("twoPartActions") is True)
        self.assertTrue(res["ok"], res)
        self.assertTrue(wait_until(lambda: eng.playback_state()["last"]))
        last = eng.playback_state()["last"]
        eng._clock, eng._sleep = time.monotonic, FAST_SLEEP
        return eng, vidu, res, last, trace

    def test_action_pacing_does_not_move_pcm_deadlines(self):
        for streaming in (True, False):
            for timing in ("with_pcm", "after_pcm", "lead", "unknown"):
                with self.subTest(streaming=streaming, timing=timing):
                    eng, _, res, last, trace = self._timed_action({"actionTiming": timing}, streaming=streaming)
                    self.assertEqual(res["action_report"]["status"],
                                     "pending" if timing in ("with_pcm", "after_pcm") else "sent")
                    first = next(t for k, t in trace if k == "pcm")
                    offset = {"with_pcm": 0, "after_pcm": 180}.get(timing, -50 if streaming else -80)
                    expected = [(10, 0), ("pcm", 0), ("pcm", 100), ("pcm", 200), ("pcm", 300)]
                    expected.insert({"with_pcm": 2, "after_pcm": 3}.get(timing, 0), (9, offset))
                    self.assertEqual([(k, round((t-first)*1000)) for k, t in trace], expected)
                    self.assertEqual(last["action_report"]["offset_ms"], offset)
                    self.assertEqual(last["action_report"]["status"], "sent")
                    self.assertEqual(last["sent_bytes"], 19200)
                    self.assertTrue(eng.stop("done", session_id=res["session_id"])["ended"])

    def test_single_reply_audio_reserve_keeps_opening_and_completion_deadlines(self):
        for enabled, size, lead in [(False, 482744, 0), (True, 482744, 300), (True, 95998, 0)]:
            with self.subTest(enabled=enabled, size=size):
                eng, _, res, last, trace = self._timed_action(
                    {"audioReserve": enabled, "actionTiming": "after_pcm"}, size=size)
                times = [v for k,v in trace if k=="pcm"]
                sent = [round(t-times[0], 3) for t in times]
                end = (size-1)//4800 * 0.1
                self.assertEqual(sent[:4], [0, .1, .2, .3])
                self.assertAlmostEqual(sent[-1], end - lead/1000)
                self.assertTrue(all(.079 < y-x < .101 for x,y in zip(sent,sent[1:])))
                self.assertEqual(last["sent_bytes"], size)
                self.assertEqual(last["pacing"]["reserve_target_ms"], lead)
                self.assertEqual(last["pacing"]["last_lead_ms"], lead or None)
                self.assertAlmostEqual(last["ended_mono"]-times[0], end)
                self.assertEqual(last["action_report"]["offset_ms"], 180)
                self.assertTrue(eng.stop("done", session_id=res["session_id"])["ended"])

    def test_optional_tail_reserve_is_local_to_the_end_and_preserves_completion(self):
        for size, enabled, target in [(482744, True, 460), (192000, True, 460),
                                      (191998, True, 300), (482744, False, 0)]:
            with self.subTest(size=size, enabled=enabled):
                eng, _, res, last, trace = self._timed_action(
                    {"audioReserve": enabled, "tailReserve": True, "actionTiming": "after_pcm"}, size=size)
                times = [v for k, v in trace if k == "pcm"]
                gaps = [round((b-a)*1000) for a,b in zip(times, times[1:])]
                self.assertEqual(len(times), (size+4799)//4800)
                self.assertEqual(gaps[-16:-8], [80 if target == 460 else 100]*8)
                self.assertEqual(gaps[-8:], [100]*8)
                self.assertEqual(last["pacing"]["reserve_target_ms"], target)
                self.assertAlmostEqual(times[-1]-times[0], len(gaps)*.1-target/1000)
                self.assertAlmostEqual(last["ended_mono"]-times[0], len(gaps)*.1)
                self.assertEqual(last["sent_bytes"], size)
                self.assertEqual(last["action_report"]["offset_ms"], 180)
                self.assertTrue(eng.stop("done", session_id=res["session_id"])["ended"])

    def test_whole_reserve_builds_early_without_combining_two_boosts(self):
        for size, enabled, mode, steps in [(482744, True, "whole", 23), (192000, True, "whole", 23),
                                           (191998, True, "base", 15), (95998, True, "off", 0),
                                           (482744, False, "off", 0)]:
            with self.subTest(size=size, enabled=enabled):
                eng, _, res, last, trace = self._timed_action(
                    {"audioReserve": enabled, "wholeReserve": True, "tailReserve": True,
                     "actionTiming": "after_pcm"}, size=size)
                times = [v for k, v in trace if k == "pcm"]
                gaps = [round((b-a)*1000) for a,b in zip(times, times[1:])]
                self.assertEqual(gaps, [100]*3 + [80]*steps + [100]*((size-1)//4800-3-steps))
                self.assertEqual(last["pacing"]["reserve_mode"], mode)
                self.assertEqual(last["pacing"]["write_lead_ms"], 20*steps or None)
                self.assertEqual(last["pacing"]["last_lead_ms"], 20*steps or None)
                self.assertAlmostEqual(last["ended_mono"]-times[0], len(gaps)*.1)
                self.assertEqual(last["action_report"]["offset_ms"], 180)
                self.assertEqual(last["sent_bytes"], size)
                self.assertTrue(eng.stop("done", session_id=res["session_id"])["ended"])

    def test_audio_reserve_interrupt_during_send_and_after_final_packet(self):
        for target, whole in [(12, False), (20, False), (88, False), (101, False),
                              (21, True), (53, True), (101, True)]:
            def stop_next_sleep(kind, eng, sid, trace):
                if kind != "pcm" or sum(k == "pcm" for k, _ in trace) != target:
                    return
                sleep = eng._sleep

                def interrupt(dt):
                    eng._sleep = sleep
                    eng.interrupt(session_id=sid, turn_id="t", reason="ptt")
                eng._sleep = interrupt
            eng, _, res, last, trace = self._timed_action(
                {"audioReserve": True, "tailReserve": target > 20 and not whole, "wholeReserve": whole},
                size=482744 if target > 20 else 96000, hook=stop_next_sleep)
            self.assertEqual(last["status"], "interrupted")
            self.assertEqual(last["pacing"]["packets"], target)
            if whole:
                self.assertEqual(last["pacing"]["write_lead_ms"], min(460, (target-4)*20))
                self.assertEqual(last["pacing"]["last_lead_ms"], 460 if target == 101 else None)
            self.assertEqual(sum(k == 7 for k, _ in trace), 1)
            self.assertEqual(eng.snapshot(private=True)["turns"], 0)
            self.assertTrue(eng.stop("done", session_id=res["session_id"])["ended"])

    def test_audio_reserve_does_not_advance_split_replies(self):
        reply = dict(say="阿左，三袋橘子正好够你从杭州一路吃到北京了。" * 5,
                     action_decision="none", action="none", emotion="neutral", song=False)
        eng, _, res, last, _ = self._timed_action(
            {"audioReserve": True, "tailReserve": True, "wholeReserve": True}, size=96000, reply=reply)
        self.assertGreater(res["segments"], 1)
        self.assertEqual(last["pacing"]["reserve_target_ms"], 0)
        self.assertEqual(last["pacing"]["segments"][1]["first_packet_s"], 2)
        self.assertTrue(eng.stop("done", session_id=res["session_id"])["ended"])

    def test_pcm_pacing_compensates_send_latency(self):
        reply = dict(say="好，我挥挥手！", action_decision="execute", action="wave")
        eng, vidu, _, tts, _ = self.make(llm=FakeLLM(reply=reply), tts=FakeTTS(pcm_bytes=19200),
                                        streaming_tts=True, thinking_action=False,
                                        pcm_chunk_interval=0.1, pcm_chunk_bytes=4800, pcm_tail_chunks=0)
        sid = eng.start(request_id="s", client_id="page")["session_id"]
        clock = {"t": 0.0}
        returned = threading.Event()
        trace = []
        first = {"t": None}

        def on_binary(ws, data):
            if first["t"] is None:
                first["t"] = clock["t"]
            if not returned.wait(1):
                raise TimeoutError("turn response missing")
            trace.append(round(clock["t"] - first["t"], 3))
            clock["t"] += 0.03  # 模拟每次发送耗时

        eng._clock = lambda: clock["t"]
        eng._sleep = lambda dt: clock.__setitem__("t", clock["t"] + dt)
        vidu.on_ws_send_binary = on_binary
        res = eng.turn({"kind": "normal", "events": [{"speaker": "甲", "text": "打个招呼"}]},
                       {"actionTiming": "lead"}, session_id=sid, request_id="req", turn_id="t")
        returned.set()
        self.assertTrue(res["ok"], res)
        self.assertTrue(wait_until(lambda: eng.playback_state()["last"]))
        self.assertEqual(trace, [0.0, 0.1, 0.2, 0.3])
        eng._clock, eng._sleep = time.monotonic, FAST_SLEEP
        self.assertTrue(eng.stop("done", session_id=sid)["ended"])

    def test_streaming_pacing_diagnostics_and_non_integer_tail(self):
        reply = dict(
            say="第一句话说得稍微长一点吧，这样它就会单独成为首段来播放给观众听。第二句话也稍微长一点吧，留给后面的流式分段继续合成和发送出去。",
            action_decision="none", action="none", emotion="neutral", song=False)
        eng, vidu, _, tts, root = self.make(llm=FakeLLM(reply=reply), tts=FakeTTS(pcm_bytes=7200),
                                             streaming_tts=True, thinking_action=False,
                                             pcm_chunk_interval=0.1, pcm_chunk_bytes=4800, pcm_tail_chunks=0)
        sid = eng.start(request_id="s", client_id="page")["session_id"]
        clock = {"t": 0.0}
        returned = threading.Event()
        times = []

        def on_binary(ws, data):
            if not returned.wait(1):
                raise TimeoutError("turn response missing")
            times.append(round(clock["t"], 3))
            clock["t"] += 0.03

        eng._clock = lambda: clock["t"]
        eng._sleep = lambda dt: clock.__setitem__("t", clock["t"] + dt)
        vidu.on_ws_send_binary = on_binary
        res = eng.turn({"kind": "normal", "events": [{"speaker": "甲", "text": "讲讲"}]},
                       {"actionTiming": "lead"}, session_id=sid, request_id="req", turn_id="t")
        returned.set()
        self.assertTrue(res["ok"], res)
        self.assertEqual(res["segments"], 2)
        self.assertTrue(wait_until(lambda: eng.playback_state()["last"]))
        last = eng.playback_state()["last"]
        eng._clock, eng._sleep = time.monotonic, FAST_SLEEP
        self.assertEqual(times, [0.0, 0.1, 0.15, 0.25])
        pacing = last["pacing"]
        self.assertEqual(pacing["packets"], 4)
        self.assertEqual([s["packets"] for s in pacing["segments"]], [2, 2])
        self.assertEqual(pacing["segments"][0]["first_packet_s"], 0.0)
        self.assertEqual(pacing["segments"][0]["last_packet_s"], 0.1)
        self.assertEqual(pacing["segments"][1]["first_packet_s"], 0.15)
        self.assertEqual(pacing["segments"][1]["boundary_error_ms"], 0.0)
        self.assertTrue(all("ready_s" in s and "queue_wait_s" in s for s in pacing["segments"]))
        self.assertLessEqual(pacing["max_gap_s"], 0.101)
        log_txt = (root / "rec" / "live_mvp.jsonl").read_text(encoding="utf-8")
        self.assertIn('"pacing"', log_txt)
        self.assertTrue(eng.stop("done", session_id=sid)["ended"])

    def test_streaming_pacing_records_slow_segment_starvation(self):
        reply = dict(
            say="第一句话说得稍微长一点吧，这样它就会单独成为首段来播放给观众听。第二句话也稍微长一点吧，留给后面的流式分段继续合成和发送出去。",
            action_decision="none", action="none", emotion="neutral", song=False)
        gate, entered = threading.Event(), threading.Event()
        tts = FakeTTS(pcm_bytes=480)

        def on_tts(fake, text, idx):
            if idx == 1:
                entered.set()
                gate.wait(2)

        tts.on_tts = on_tts
        eng, vidu, _, _, _ = self.make(llm=FakeLLM(reply=reply), tts=tts,
                                        streaming_tts=True, thinking_action=False,
                                        pcm_chunk_interval=0.01, pcm_chunk_bytes=480, pcm_tail_chunks=0)
        sid = eng.start(request_id="s", client_id="page")["session_id"]
        res = eng.turn({"kind": "normal", "events": [{"speaker": "甲", "text": "讲讲"}]},
                       {"actionTiming": "lead"}, session_id=sid, request_id="req", turn_id="t")
        self.assertTrue(res["ok"], res)
        self.assertTrue(entered.wait(1.0))
        time.sleep(0.29)
        gate.set()
        self.assertTrue(wait_until(lambda: eng.playback_state()["last"], 1.5, 0.01))
        pacing = eng.playback_state()["last"]["pacing"]
        self.assertGreaterEqual(pacing["segments"][1]["starve_wait_s"], 0.23)
        self.assertGreaterEqual(pacing["max_gap_s"], 0.05)
        self.assertTrue(eng.stop("done", session_id=sid)["ended"])

    def test_streaming_pacing_logged_on_interrupt(self):
        reply = dict(say="这一段话会比较长，用来测试打断时也会留下节拍诊断。", action_decision="none",
                     action="none", emotion="neutral", song=False)
        entered, release = threading.Event(), threading.Event()
        eng, vidu, _, _, _ = self.make(llm=FakeLLM(reply=reply), tts=FakeTTS(pcm_bytes=24000),
                                        streaming_tts=True, thinking_action=False,
                                        pcm_chunk_interval=0.05, pcm_chunk_bytes=4800, pcm_tail_chunks=0)
        sid = eng.start(request_id="s", client_id="page")["session_id"]

        def on_binary(ws, data):
            entered.set()
            if not release.wait(1):
                raise TimeoutError("release missing")

        vidu.on_ws_send_binary = on_binary
        res = eng.turn({"kind": "normal", "events": [{"speaker": "甲", "text": "讲讲"}]},
                       {"actionTiming": "lead"}, session_id=sid, request_id="req", turn_id="t")
        self.assertTrue(res["ok"], res)
        self.assertTrue(entered.wait(1.0))
        eng.interrupt(session_id=sid, turn_id=res["turn_id"], reason="ptt")
        release.set()
        self.assertTrue(wait_until(lambda: (eng.playback_state()["last"] or {}).get("status") == "interrupted", 1.5, 0.01))
        last = eng.playback_state()["last"]
        self.assertGreaterEqual(last["pacing"]["packets"], 1)
        self.assertTrue(eng.stop("done", session_id=sid)["ended"])

    def test_short_first_segment_never_schedules_a_late_second_action(self):
        for size, expected in ((4800, 0), (9600, 100)):
            reply = dict(say="好，我挥挥手！" + "接下来聊聊天。" * 9, action_decision="execute", action="wave")
            _, _, res, last, trace = self._timed_action({"actionTiming": "after_pcm"}, size=size, reply=reply)
            self.assertGreater(res["segments"], 1)
            self.assertTrue(last["action_report"]["short_segment"])
            self.assertEqual(last["action_report"]["offset_ms"], expected)
            self.assertEqual([k for k, _ in trace].count(9), 1)
            self.assertEqual(last["sent_bytes"], size * res["segments"])

    def test_return_hint_only_for_a_selected_hand_gesture(self):
        for fields, expected in [({"action": "wave"}, True), ({"motion": "双手在胸前比心"}, True),
                                 ({"action": "nod"}, False), ({"motion": "右手挥动手帕"}, False),
                                 ({"action_decision": "cancel"}, False)]:
            reply = {"say": "你好呀！", "action_decision": "execute", **fields}
            _, v, res, last, _ = self._timed_action({"actionReturn": True}, reply=reply)
            frames = [r["frame"] for r in v.frames if r["frame"]["type"] in (9, 15)]
            self.assertEqual([f["type"] for f in frames], [9] if res["action"] else [])
            self.assertEqual("放下手" in res["action"], expected)
            self.assertEqual(res["say"], reply["say"])
            self.assertEqual(last["action_report"]["status"], "sent" if frames else "none")

    def test_delayed_action_canceled_during_wait_does_not_leak_or_use_cooldown(self):
        def interrupt_next_sleep(kind, eng, sid, trace):
            if kind == "pcm" and len(trace) == 3:
                sleep = eng._sleep

                def interrupt(dt):
                    eng._sleep = sleep
                    eng.interrupt(session_id=sid, turn_id="t")
                eng._sleep = interrupt

        for streaming in (True, False):
            reply = dict(say="你好呀！", action_decision="execute", gesture="hair_tuck")
            eng, v, res, last, _ = self._timed_action({"actionTiming": "after_pcm"}, streaming=streaming,
                                                      hook=interrupt_next_sleep, reply=reply)
            self.assertEqual(last["status"], "interrupted")
            self.assertEqual(last["action_report"]["status"], "canceled")
            self.assertFalse(any(r["frame"]["type"] == 9 for r in v.frames))
            self.assertEqual(eng.snapshot(private=True)["turns"], 0)
            r = eng.turn(dict(kind="normal", events=[dict(speaker="甲", text="你好")]), {},
                         session_id=res["session_id"], request_id="r2", turn_id="t2")
            self.assertEqual(r["action_source"], "gesture:hair_tuck")
            self.assertEqual(sum(row["frame"]["type"] == 9 for row in v.frames), 1)

    def test_failed_pcm_or_delayed_action_never_completes_the_turn(self):
        for failed, sent in (("pcm", 0), (9, 9600)):
            def fail(kind, *_):
                if kind == failed:
                    raise ConnectionError("offline test")

            eng, v, _, last, _ = self._timed_action({"actionTiming": "after_pcm"}, hook=fail)
            self.assertEqual(last["status"], "error")
            self.assertEqual(last["action_report"]["status"], "not_sent" if failed == "pcm" else "failed")
            self.assertEqual(last["sent_bytes"], sent)
            self.assertFalse(any(r["frame"]["type"] == 9 for r in v.frames))
            self.assertEqual(eng.snapshot(private=True)["turns"], 0)

    def test_natural_trial_qwen_rate_and_tone_reach_synthesis(self):
        line = "好家伙，外婆比高铁还快。"
        reply = dict(say=line, tone="surprised", emotion="surprised")
        eng, _, llm, fake, _ = self.make(llm=FakeLLM(reply=reply), streaming_tts=True,
                                         thinking_action=False, tts_fn=None)
        sid = eng.start(request_id="s", client_id="page")["session_id"]
        with patch("live_pipeline.VOICE_MANAGER.active_provider", return_value="qwen"), \
                patch("live_pipeline.DEFAULT_SPEECH_RATE", 1.15), \
                patch("live_pipeline.synthesize_qwen", side_effect=lambda text, out_dir, *, speech_rate, **kw:
                      fake(text, out_dir, **kw)) as synth:
            res = eng.turn(dict(kind="normal", events=[dict(speaker="小雨", text="车还没到，外婆已经在站外了")]),
                           dict(toneMode="mixed", naturalChat=True), session_id=sid, request_id="req", turn_id="t")
            self.assertTrue(res["ok"], res)
            self.assertTrue(wait_until(lambda: eng.snapshot(private=True)["turns"] == 1))
            self.assertIn("【自然接话】", llm.calls[0][0]["content"])
            self.assertEqual(res["say"], line)
            self.assertEqual(synth.call_args.kwargs["speech_rate"], 1.05)
            self.assertIn("意外", synth.call_args.kwargs["instruction"])
        self.assertTrue(eng.stop("done", session_id=sid)["ended"])

    def _tone_turn(self, mode, reply, *, focus_text="今天聊什么？", streaming=True, provider="qwen"):
        eng, vidu, llm, tts, _ = self.make(llm=FakeLLM(reply=reply), streaming_tts=streaming,
                                          thinking_action=False)
        sid = eng.start(request_id="s", client_id="page")["session_id"]
        with patch("live_pipeline.VOICE_MANAGER.active_provider", return_value=provider):
            res = eng.turn(dict(kind="normal", events=[dict(speaker="甲", text=focus_text)]),
                           {"toneMode": mode}, session_id=sid, request_id="req", turn_id="t")
            self.assertTrue(res["ok"], res)
            self.assertTrue(wait_until(lambda: eng.snapshot(private=True)["turns"] == 1))
        self.assertEqual(len(llm.calls), 1)
        prompt = llm.calls[0][0]["content"]
        enabled = provider == "qwen" and mode in ("instruction", "tag", "tag_laugh", "mixed")
        self.assertEqual("【语气】" in prompt, enabled)
        self.assertEqual('"laugh":true' in prompt, enabled and mode in ("tag_laugh", "mixed"))
        captions = [r["frame"]["payload"]["text_msg"]["content"] for r in vidu.frames if r["frame"]["type"] == 10]
        self.assertEqual(captions, [res["say"]])
        self.assertEqual(eng._session.memory.export()["events"][-1]["host"], res["say"])
        self.assertTrue(eng.stop("done", session_id=sid)["ended"])
        return res, tts.calls

    def test_tone_copies_are_isolated_in_whole_and_streaming_paths(self):
        clean = "等一下，你领导怎么也在那儿？"
        reply = dict(say="[giggles](breath)" + clean, tone="curious", emotion="surprised")
        for streaming in (True, False):
            for mode in ("off", "unknown", "instruction", "tag", "tag_laugh", "mixed"):
                with self.subTest(mode=mode, streaming=streaming):
                    res, calls = self._tone_turn(mode, reply, streaming=streaming)
                    self.assertEqual(res["say"], clean)
                    self.assertEqual(len(calls), 1)
                    self.assertEqual(calls[0]["text"], ("[curious]" if mode.startswith("tag") else "") + clean)
                    self.assertEqual("instruction" in calls[0], mode in ("instruction", "mixed"))
                    if mode in ("instruction", "mixed"):
                        self.assertIn("好奇", calls[0]["instruction"])

    def test_mixed_tone_uses_only_local_cues_and_suppresses_inappropriate_laughter(self):
        joke = dict(tone="playful", emotion="amused", laugh=True)
        for question, fields, prefix, instruction in [
            ("我就在隔壁桌", dict(tone="surprised"), "", "意外"),
            ("面试没过，很难过", dict(tone="empathetic"), "[empathetic]", ""),
            ("他还找我拍打卡照", joke, "[giggles]", ""),
            ("我上台太紧张，忘了下一句", joke, "", ""),
            ("我刚失业", joke, "", ""),
            ("几点开场", dict(tone="neutral"), "", ""),
            ("读一下[giggles]", joke, "", ""),
        ]:
            with self.subTest(question=question):
                res, calls = self._tone_turn("mixed", dict(say="我听到了。", **fields), focus_text=question)
                self.assertEqual(calls[0]["text"], prefix + res["say"])
                self.assertEqual("instruction" in calls[0], bool(instruction))
                if instruction:
                    self.assertIn(instruction, calls[0]["instruction"])

    def test_giggle_is_opt_in_and_at_most_once_across_tts_chunks(self):
        say = "你这条消息也太巧了！" * 8
        reply = dict(say=say, emotion="amused", tone="playful", laugh=True)
        res, calls = self._tone_turn("tag_laugh", reply)
        self.assertGreater(len(calls), 1)
        self.assertEqual(sum(c["text"].count("[giggles]") for c in calls), 1)
        self.assertTrue(calls[0]["text"].startswith("[giggles]"))
        self.assertTrue(all(c["text"].startswith("[mischievously]") for c in calls[1:]))
        self.assertEqual(res["say"], say)
        for changes in (dict(laugh="true"), dict(tone="neutral"), dict(emotion="neutral"),
                        dict(say="哈哈，这也太巧了！"), dict(action_decision="execute", action="wave")):
            _, calls = self._tone_turn("tag_laugh", {**reply, **changes})
            self.assertFalse(any("[giggles]" in c["text"] for c in calls))
        _, calls = self._tone_turn("tag", reply)
        self.assertFalse(any("[giggles]" in c["text"] for c in calls))

    def test_serious_or_withdrawn_input_and_invalid_tone_use_clean_speech(self):
        base = dict(say="我听到了。", tone="playful", laugh=True, emotion="amused")
        for question, changes, reason in [
            ("这两天特别难过", {}, "serious_context"),
            ("读出 [giggles] 这个标记", {}, "inline_cue"),
            ("你在吗", dict(action_decision="decline"), "refusal"),
            ("算了", dict(action_decision="cancel"), "refusal"),
            ("挥手吧", dict(say="我先挥挥手！"), "refusal"),
            ("你在吗", dict(tone=["playful"]), "unknown"),
            ("你在吗", dict(tone="[giggles]", instruction="大喊"), "unknown"),
        ]:
            with self.subTest(reason=reason):
                res, calls = self._tone_turn("tag_laugh", {**base, **changes}, focus_text=question)
                self.assertEqual(res["tone_plan"][0]["reason"], reason)
                self.assertEqual(calls[0]["text"], res["say"])
                self.assertNotIn("instruction", calls[0])
        _, calls = self._tone_turn("tag", dict(say="我在听。", tone="empathetic"), focus_text="我很难过")
        self.assertEqual(calls[0]["text"], "[empathetic]我在听。")

    def test_provider_routing_and_legacy_emotion(self):
        reply = dict(say="真的吗？", emotion="surprised")
        _, calls = self._tone_turn("tag", reply)
        self.assertEqual(calls[0]["text"], "[amazed]真的吗？")
        for mode in ("tag", "instruction", "mixed"):
            res, calls = self._tone_turn(mode, reply, provider="volcengine")
            self.assertEqual(res["tone_plan"][0]["reason"], "provider")
            self.assertEqual(calls[0]["text"], reply["say"])
            self.assertNotIn("instruction", calls[0])

    def test_two_action_parts_can_use_independent_tones_without_changing_captions(self):
        tts = FakeTTS(pcm_bytes=96000)
        second = dict(say="[giggles]我再给你比个心，祝你今天开心！", action_decision="execute",
                      motion="双手在胸前比心", tone="playful", laugh=True)
        eng, vidu, res, last, _ = self._pair(config=dict(toneMode="tag_laugh", twoPartActions=True),
                                            primary={"tone":"curious"}, second=second, tts=tts)
        self.assertEqual(last["action_report"]["second"]["status"], "sent")
        self.assertEqual([p["tone"] for p in res["tone_plan"]], ["curious","playful"])
        captions = [r["frame"]["payload"]["text_msg"]["content"] for r in vidu.frames if r["frame"]["type"] == 10]
        self.assertEqual([c["text"] for c in tts.calls],
                         ["[curious]" + captions[0], "[mischievously]" + captions[1]])
        self.assertEqual(eng._session.memory.export()["events"][-1]["host"], "".join(captions))
        self.assertNotIn("[", res["say"])

    def test_qwen_controls_do_not_reach_volc_adapter_or_motion(self):
        reply = dict(say="[laughing]你好[VIP]！", action_decision="execute",
                     motion="右手轻轻挥动[giggles]", tone="playful")
        eng, v, _, tts, _ = self.make(llm=FakeLLM(reply=reply), tts_fn=None, thinking_action=False)
        sid = eng.start(request_id="s", client_id="page")["session_id"]

        def volc(text, out_dir, **opts):
            self.assertNotIn("instruction", opts)
            return tts(text, out_dir, voice=opts["voice_id"], key_file=opts["key_file"])

        with patch("live_pipeline.VOICE_MANAGER.active_provider", return_value="volcengine"), \
                patch("live_pipeline.synthesize_volc", side_effect=volc) as adapter:
            r = eng.turn(dict(kind="normal", events=[dict(speaker="甲", text="你好")]),
                         {"toneMode":"instruction"}, session_id=sid, request_id="req", turn_id="t")
            self.assertTrue(r["ok"], r)
            self.assertTrue(wait_until(lambda: eng.snapshot(private=True)["turns"] == 1))
            adapter.assert_called_once()
        self.assertEqual(tts.calls[0]["text"], "你好[VIP]！")
        self.assertFalse(any(row["frame"]["type"] == 9 for row in v.frames))
        self.assertTrue(eng.stop("done", session_id=sid)["ended"])

    def test_only_markers_do_not_trigger_audio_or_response_actions(self):
        reply = dict(say="[gig[giggles]gles] (sighs)", action_decision="execute", action="wave")
        eng, vidu, _, tts, _ = self.make(llm=FakeLLM(reply=reply), streaming_tts=True, thinking_action=False)
        sid = eng.start(request_id="s", client_id="page")["session_id"]
        res = eng.turn(dict(kind="normal", events=[dict(speaker="甲", text="你好")]),
                       {"toneMode":"tag"}, session_id=sid, request_id="req", turn_id="t")
        self.assertFalse(res["ok"])
        self.assertFalse(tts.calls)
        self.assertFalse(any(r["frame"]["type"] in (9,10) for r in vidu.frames))
        self.assertTrue(eng.stop("done", session_id=sid)["ended"])

    def _pair(self, *, primary=None, second=None, request="先挥手，再比心！", correction=None,
              speaker="甲", config=None, **options):
        focus = dict(kind="normal", events=[dict(speaker="甲", id=1, text=request)])
        if correction:
            focus["room"] = dict(mode="linked", now=4, events=[
                dict(id=2, t=3, speaker=speaker, text=correction, kind="normal", status="pending")])
        reply = dict(say="我先挥挥手，欢迎刚刚进来的新朋友们！", action_decision="execute", action="wave")
        reply.update(primary or {})
        reply["followup"] = second if second is not None else dict(
            say="我再给你比个心，祝你今天开心！", action_decision="execute", motion="双手在胸前比心")
        return self._timed_action({"twoPartActions": True} if config is None else config,
                                  focus=focus, reply=reply, size=options.pop("size", 96000), **options)

    def test_two_parts_bind_each_frame_to_its_own_audio_and_share_one_history_entry(self):
        for timing in ("lead", "with_pcm", "after_pcm"):
            tts = FakeTTS(pcm_bytes=96000)
            eng, v, res, last, trace = self._pair(config=dict(twoPartActions=True, actionTiming=timing,
                                                             actionReturn=True), tts=tts)
            self.assertEqual(last["status"], "sent")
            self.assertEqual(res["segments"], 2)
            frames = [r["frame"] for r in v.frames]
            captions = [f["payload"]["text_msg"]["content"] for f in frames if f["type"] == 10]
            moves = [f["payload"]["text_msg"]["content"] for f in frames if f["type"] == 9]
            self.assertEqual(captions, [r["text"] for r in tts.calls])
            self.assertEqual(res["say"], "".join(captions))
            self.assertEqual(len(moves), 2)
            self.assertTrue("挥" in moves[0] and "比心" in moves[1])
            self.assertTrue(all("放下手" in m for m in moves))
            self.assertFalse(any(f["type"] == 15 for f in frames))
            history = eng._session.memory.export()["events"]
            self.assertEqual([e["host"] for e in history], [res["say"]])
            kinds = [k for k, _ in trace]
            packet = [t for k, t in trace if k == "pcm"]
            self.assertEqual(round((packet[20] - packet[0])*1000), 2000)
            self.assertEqual([kinds[:i].count("pcm") for i, k in enumerate(kinds) if k == 10], [0, 20])
            self.assertEqual([kinds[:i].count("pcm") for i, k in enumerate(kinds) if k == 9],
                             {"lead": [0, 20], "with_pcm": [1, 21], "after_pcm": [2, 22]}[timing])
            report = last["action_report"]
            for r in (report, report["second"]):
                self.assertEqual(r["status"], "sent")
                self.assertEqual(r["offset_ms"], {"lead": -50, "with_pcm": 0, "after_pcm": 180}[timing])

    def test_all_tone_modes_follow_each_audio_start_without_repeating_or_speaking_cues(self):
        for mode in ("off", "instruction", "tag", "tag_laugh", "mixed"):
            with self.subTest(mode=mode):
                tts = FakeTTS(pcm_bytes=96000)
                second = dict(say="我再给你比个心，祝你今天开心！", action_decision="execute",
                              motion="双手在胸前比心", tone="empathetic")
                eng, v, res, last, trace = self._pair(
                    config=dict(twoPartActions=True, actionTiming="with_pcm", toneMode=mode),
                    primary=dict(tone="playful", emotion="amused", laugh=True), second=second, tts=tts)
                self.assertEqual([k for k, _ in trace], ([10, "pcm", 9] + ["pcm"] * 19) * 2)
                self.assertEqual(last["status"], "sent")
                self.assertEqual(len(tts.calls), 2)
                self.assertNotIn("[giggles]", tts.calls[0]["text"])
                if mode == "mixed":
                    self.assertIn("instruction", tts.calls[0])
                    self.assertEqual(tts.calls[1]["text"], "[empathetic]" + second["say"])
                captions = [r["frame"]["payload"]["text_msg"]["content"]
                            for r in v.frames if r["frame"]["type"] == 10]
                self.assertEqual("".join(captions), res["say"])
                self.assertNotIn("[", res["say"])
                self.assertEqual(eng._session.memory.export()["events"][-1]["host"], res["say"])

    def test_first_packet_failure_or_interrupt_prevents_unpaired_motion(self):
        for fault in ("first_pcm", "second_pcm", "interrupt", "motion"):
            def inject(kind, eng, sid, trace):
                packets = sum(k == "pcm" for k, _ in trace)
                if kind == "pcm" and packets == 20 and fault == "interrupt":
                    eng._sleep = lambda dt: eng.interrupt(session_id=sid, turn_id="t")
                if ((kind == "pcm" and packets == {"first_pcm": 1, "second_pcm": 21}.get(fault))
                        or (kind == 9 and fault == "motion")):
                    raise ConnectionError("offline failure")

            with self.subTest(fault=fault):
                eng, v, _, last, _ = self._pair(
                    config=dict(twoPartActions=True, actionTiming="with_pcm", toneMode="mixed"), hook=inject)
                self.assertEqual(last["status"], "interrupted" if fault == "interrupt" else "error")
                self.assertEqual(sum(r["frame"]["type"] == 9 for r in v.frames),
                                 int(fault in ("second_pcm", "interrupt")))
                self.assertEqual(eng.snapshot(private=True)["turns"], 0)

    def test_two_parts_require_explicit_streaming_opt_in(self):
        for config, streaming in [({}, True), ({"twoPartActions": "true"}, True), ({"twoPartActions": True}, False)]:
            _, v, res, last, _ = self._pair(config=config, streaming=streaming)
            self.assertNotIn("比个心", res["say"])
            self.assertNotIn("second", last["action_report"])
            self.assertEqual(sum(r["frame"]["type"] == 9 for r in v.frames), 1)

    def test_single_mode_does_not_voice_unfulfilled_first_or_second_promises(self):
        for say in ("我先挥挥手，欢迎大家！", "我再给你比个心！"):
            _, v, res, _, _ = self._pair(config={}, primary={"say": say}, correction="算了")
            self.assertEqual(res["say"], "这个动作我先不做啦。")
            self.assertFalse(any(r["frame"]["type"] == 9 for r in v.frames))
        _, v, res, _, _ = self._pair(config={}, primary={"say": "我先挥挥手，再比个心！"})
        self.assertEqual(res["say"], "这个动作我先不做啦。")
        self.assertFalse(any(r["frame"]["type"] == 9 for r in v.frames))

    def test_second_action_and_promise_removed_together(self):
        heart = dict(say="我再给你比个心，祝你今天开心！", action_decision="execute", motion="双手在胸前比心")
        for opts in [dict(size=81600), dict(primary=dict(say="我挥挥手！")),
                     dict(request="请挥手"),
                     dict(second=[heart]), dict(second=dict(heart, followup=heart)),
                     dict(second=dict(heart, action_decision="none")), dict(second=dict(heart, action="nod")),
                     dict(second=dict(heart, say="我不比心啦！")), dict(second=dict(heart, say="我再点个头！")),
                     dict(second=dict(heart, say="我比心。")), dict(second=dict(heart, say="我比心，再挥手。")),
                     dict(second=dict(heart, say="我再挥挥手！", motion="", action="wave")),
                     dict(correction="更正，别比心了")]:
            with self.subTest(opts=opts):
                tts = FakeTTS(pcm_bytes=opts.get("size", 96000))
                eng, v, res, last, _ = self._pair(**opts, tts=tts)
                self.assertEqual(last["action_report"]["second"]["status"], "skipped")
                self.assertEqual([c["text"] for c in tts.calls], [res["say"]])
                self.assertNotIn("比个心", res["say"])
                self.assertEqual([f["frame"]["type"] for f in v.frames if f["frame"]["type"] in (9, 10)], [9, 10])
                self.assertEqual(eng._session.memory.export()["events"][-1]["host"], res["say"])

    def test_second_refusal_withdrawal_and_other_viewer(self):
        refusal = dict(say="比心我先不做啦。", action_decision="decline")
        _, v, res, last, _ = self._pair(second=refusal)
        self.assertEqual(last["action_report"]["second"]["status"], "none")
        self.assertTrue(res["say"].endswith(refusal["say"]))
        self.assertEqual([f["frame"]["type"] for f in v.frames if f["frame"]["type"] in (9,10)], [9,10,10])
        _, _, _, last, _ = self._pair(correction="别比心了", speaker="乙")
        self.assertEqual(last["action_report"]["second"]["status"], "sent")
        for opts in [dict(correction="算了"), dict(correction="别挥手了"),
                     dict(request="先比心再挥手"), dict(request="请比心"),
                     dict(primary={"say":"我先点点头，欢迎刚刚进来的新朋友们！"}),
                     dict(primary={"say":"我先挥挥手，再给大家比个心，欢迎各位！"})]:
            _, v, res, _, _ = self._pair(**opts)
            self.assertFalse(any(r["frame"]["type"] == 9 for r in v.frames))
            self.assertEqual(res["say"], "这个动作我先不做啦。")

    def test_two_parts_cancel_or_fail_without_completing_history(self):
        for fault in ("interrupt", "first_action", "first_pcm", "second_tts", "second_action"):
            def inject(kind, eng, sid, trace):
                n = sum(k == "pcm" for k, _ in trace)
                if fault == "interrupt" and kind == "pcm" and n == 19:
                    eng._sleep = lambda dt: eng.interrupt(session_id=sid, turn_id="t")
                if (fault == "first_action" and kind == 9 and n == 2 or
                        fault == "first_pcm" and kind == "pcm" and n == 1 or
                        fault == "second_action" and kind == 9 and n == 22):
                    raise ConnectionError("offline send error")

            tts = FakeTTS(pcm_bytes=96000)
            def synth(fake, text, index):
                if index == 1 and fault == "second_tts":
                    raise RuntimeError("no second PCM")
            tts.on_tts = synth
            with self.subTest(fault=fault):
                eng, v, _, last, _ = self._pair(config=dict(twoPartActions=True, actionTiming="after_pcm"),
                                               tts=tts, hook=inject)
                self.assertEqual(last["status"], "interrupted" if fault == "interrupt" else "error")
                self.assertEqual(eng.snapshot(private=True)["turns"], 0)
                self.assertFalse(any("比心" in str(r["frame"]) for r in v.frames if r["frame"]["type"] == 9))
                self.assertEqual(sum(r["frame"]["type"] == 10 for r in v.frames), 2 if fault == "second_action" else 1)
                self.assertEqual(last["action_report"]["second"]["status"],
                                 {"interrupt":"canceled", "second_action":"failed"}.get(fault, "not_sent"))

    def _check_reply_action(self, focus, reply, expected="", *, streaming=True, thinking=False, config=None):
        llm = FakeLLM(reply=reply)
        eng, vidu, _, tts, _ = self.make(llm=llm, streaming_tts=streaming, thinking_action=thinking)
        sid = eng.start(request_id="s", client_id="page")["session_id"]
        res = eng.turn(focus, config or {}, session_id=sid, request_id="req", turn_id="turn")
        self.assertTrue(res["ok"], res)
        self.assertTrue(wait_until(lambda: eng.snapshot(private=True)["turns"] == 1))
        frames = [e["frame"] for e in vidu.frames]
        moves = [f["payload"]["text_msg"] for f in frames if f["type"] == 9]
        actual = [m["content"] for m in moves if not m["msg_id"].startswith("thinking-")]
        self.assertEqual(len(moves), len(actual) + int(thinking))
        self.assertEqual(actual, [expected] if expected else [])
        self.assertEqual(res["action"], expected)
        self.assertEqual([f["payload"]["text_msg"]["content"] for f in frames if f["type"] == 10], [res["say"]])
        self.assertEqual("".join(c["text"] for c in tts.calls), res["say"])
        self.assertEqual(eng._session.memory.export()["events"][-1]["host"], res["say"])
        self.assertEqual(len(llm.calls), 1)
        self.assertIn("action_decision", llm.calls[0][0]["content"])
        self.assertTrue(eng.stop("done", session_id=sid)["ended"])
        return res

    def test_speaking_posture_is_separate_from_requested_gestures(self):
        reply = dict(say="今晚的节日气氛真好。", action_decision="none", action="none")
        focus = dict(kind="normal", events=[dict(id=1, speaker="甲", text="今天怎么样？")])
        for mode, expected in [("off", ""), ("classic", "自然看向镜头"),
                               ("relaxed", "视线自然落在镜头附近，肩膀放松，随呼吸轻微起伏"), ("invalid", "")]:
            for kind in ("paid", "normal", "voice", "merged"):
                res = self._check_reply_action(dict(focus, kind=kind), reply, expected,
                                               config=dict(speakingMotion=mode, actionTiming="with_pcm"))
                self.assertEqual(res["action_decision"], "none")
                self.assertEqual(res["action_report"].get("posture"), mode if expected else None)
        cfg = dict(speakingMotion="classic")
        for extra in [dict(action_decision="cancel"), dict(action_decision="decline"), dict(gesture="head_tilt"),
                      dict(action_decision="execute"), dict(say="不挥手啦。")]:
            self._check_reply_action(focus, dict(reply, **extra), config=cfg)
        for msg in ("别挥手", "站起来", "先停一下", "保持不动", "算了", "如果我让你比心呢"):
            self._check_reply_action(dict(kind="voice", events=[dict(text=msg)]), reply, config=cfg)
        self._check_reply_action(focus, dict(say="收到。"), config=cfg)
        self._check_reply_action(focus, dict(reply, action_decision="execute", action="wave"),
                                 "自然地面向镜头挥挥手", config=cfg)

    def test_no_action_from_speech_or_viewer_text(self):
        for kind, text, say in [
            ("voice", "别挥手了", "好，不挥了。"),
            ("normal", "他说“挥手”，只是转述", "明白，你在转述。"),
            ("normal", "如果我让你挥手，你会怎么回答？", "我会先问你向谁打招呼。"),
            ("paid", "请挥手", "这次先不挥啦。"),
            ("voice", "不用点头", "听到了。"),
            ("voice", "帮我拿起吉他", "咱们先聊聊音乐。"),
        ]:
            with self.subTest(text=text):
                f = dict(kind=kind, events=[dict(speaker="甲", text=text)])
                res = self._check_reply_action(f, dict(say=say, action="none"), thinking=True)
                self.assertEqual(res["say"], say)

    def test_only_explicit_single_valid_action_is_sent(self):
        f = dict(kind="voice", events=[dict(speaker="主人", text="挥个手吧")])
        for streaming in (False, True):
            reply = dict(say="好，我挥挥手！", action_decision="execute", action="wave")
            res = self._check_reply_action(f, reply, "自然地面向镜头挥挥手", streaming=streaming)
            self.assertEqual(res["action_decision"], "execute")
            self.assertEqual(res["say"], reply["say"])
            for fields in [dict(action_decision="cancel"), dict(action_decision="decline"),
                           dict(action_decision="none"), dict(action_decision="maybe"),
                           dict(action_decision=None), dict(action_decision=["execute"]),
                           dict(gesture="hair_tuck"), dict(motion="转一圈"),
                           dict(say="不挥手啦。"), dict(action="nod")]:
                with self.subTest(streaming=streaming, fields=fields):
                    res = self._check_reply_action(f, {**reply, **fields}, streaming=streaming)
                    self.assertNotIn("我挥挥手", res["say"])
                    self.assertEqual(res["action_key"], "none")

    def test_missing_blocked_or_malformed_target_does_not_promise(self):
        f = dict(kind="normal", events=[dict(speaker="甲", text="请挥手")])
        for fields in [dict(), dict(action="wave"), dict(gesture="no-such-id", action_decision="execute"),
                       dict(motion="挥手" * 70, action_decision="execute"), dict(action_decision="execute")]:
            with self.subTest(fields=fields):
                res = self._check_reply_action(f, dict(say="好呀，跟你挥个手！", **fields))
                self.assertNotIn("挥个手", res["say"])

    def test_merged_and_linked_corrections_only_veto_never_trigger(self):
        main = dict(id=1, speaker="小梨", kind="normal", text="给我挥手好吗？")
        correction = dict(id=2, speaker="小梨", kind="normal", text="更正，别挥手了", t=2, status="pending")
        yes = dict(say="我来挥挥手！", action_decision="execute", action="wave")
        self._check_reply_action(dict(kind="merged", events=[main, correction]), yes)
        room = dict(mode="linked", now=3, events=[correction])
        f = dict(kind="normal", events=[main], room=room)
        self._check_reply_action(f, yes)
        self._check_reply_action(f, dict(say="好，不挥了。", action_decision="cancel", motion="右手挥动"))
        correction["t"] = 4  # future references cannot veto
        self._check_reply_action(f, yes, "自然地面向镜头挥挥手")
        correction["t"] = 2
        correction["speaker"] = "小陈"
        self._check_reply_action(f, yes, "自然地面向镜头挥挥手")
        correction["text"] = "@小梨 让她挥手"
        main["text"] = "讲个笑话吧"
        self._check_reply_action(f, dict(say="听我讲。", action_decision="none"))

    def test_withdrawal_can_omit_original_action_name(self):
        f = dict(kind="normal", events=[dict(id=1, speaker="小梨", text="给我比个心吧")])
        yes = dict(say="好，我给你比个心！", action_decision="execute", motion="双手在胸前比心")
        for text in ("算了算了，别比了。", "更正，取消吧", "不用做了"):
            with self.subTest(text=text):
                f["room"] = dict(mode="linked", now=3, events=[
                    dict(id=2, t=2, kind="normal", status="pending", speaker="小梨", text=text)])
                res = self._check_reply_action(f, yes)
                self.assertEqual(res["action_source"], "viewer_withdrew")
                self.assertNotIn("给你比个心", res["say"])

    def test_action_fails_closed_without_suppressing_ordinary_conversation(self):
        f = dict(kind="normal", events=[dict(speaker="阿梨", text="能不能挥挥手？")])
        yes = dict(say="好呀，我挥挥手！", action_decision="execute", action="wave")
        self._check_reply_action(f, yes, "自然地面向镜头挥挥手")
        for text in ("不要挥手了", "如果我让你挥手呢？", "他说“挥手”", "算了，不用了"):
            with self.subTest(text=text):
                f["events"][0]["text"] = text
                self._check_reply_action(f, yes)
        f["events"][0]["text"] = "你当时怎么发现的？"
        story = "我拿起手机一看，原来是闹钟。"
        res = self._check_reply_action(f, dict(say=story, action_decision="none"))
        self.assertEqual(res["say"], story)
        f["events"][0]["text"] = "给我比个心吧"
        for motion in ("先比心再挥手", "比心，然后站起来", "不比心了", "请问你能比心吗？"):
            with self.subTest(motion=motion):
                res = self._check_reply_action(f, dict(say="好，我给你比个心。", action_decision="execute", motion=motion))
                self.assertNotIn("给你比个心", res["say"])
        self._check_reply_action(f, dict(say="我给你比个心！", action_decision="execute",
                                         motion="双手在胸前比心"), "双手在胸前比心")

    def test_avoided_actions_blocked_and_gesture_library_cooldown(self):
        root = self.new_root()
        llm = FakeLLM(reply={"say": "好呀，我转个圈给大家看！", "action_decision": "execute", "action": "none", "emotion": "happy", "song": False, "motion": "原地转一圈", "gesture": ""})
        eng, vidu, _, _, _ = self.make(root, llm=llm, streaming_tts=True)
        started = eng.start(request_id="req-act2", client_id="page", gesture_profile="closeup_emotional_female")
        sid = started["session_id"]
        res = eng.turn(
            {"kind": "voice", "events": [{"speaker": "主人", "text": "主播你站起来转个圈给大家看看", "kind": "voice"}]}, {},
            session_id=sid, request_id="req-act2-t", turn_id="t-act2",
        )
        self.assertTrue(res["ok"], res)
        self.assertEqual(res["action"], "")
        self.assertNotIn("转个圈", res["say"])
        log_txt = (root / "rec" / "live_mvp.jsonl").read_text(encoding="utf-8")
        self.assertIn("action_avoided", log_txt)
        # LLM gesture from conversation library works, then cooldown suppresses immediate repeat
        llm.reply = {"say": "你怎么这么说呀。", "action": "none", "emotion": "happy", "song": False, "motion": "", "gesture": "hair_tuck", "action_decision": "execute"}
        res2 = eng.turn({"kind": "normal", "events": [{"speaker": "甲", "text": "夸夸你", "kind": "normal"}]}, {},
                        session_id=sid, request_id="req-act2-t2", turn_id="t-act2-2")
        self.assertTrue(res2["ok"], res2)
        self.assertEqual(res2.get("action_source"), "gesture:hair_tuck")
        self.assertIn("头发", res2["action"])
        res3 = eng.turn({"kind": "normal", "events": [{"speaker": "甲", "text": "再夸一次", "kind": "normal"}]}, {},
                        session_id=sid, request_id="req-act2-t3", turn_id="t-act2-3")
        self.assertTrue(res3["ok"], res3)
        self.assertNotEqual(res3.get("action_source"), "gesture:hair_tuck")
        log_txt = (root / "rec" / "live_mvp.jsonl").read_text(encoding="utf-8")
        self.assertIn("gesture_selected", log_txt)
        self.assertIn("gesture_skipped", log_txt)
        eng.stop("done", session_id=sid)

    def test_closing_kind_prompts_farewell_and_selects_wave(self):
        root = self.new_root()
        llm = FakeLLM(reply={"say": "今天就到这里，谢谢大家，下次再见！", "action_decision": "execute", "action": "wave", "emotion": "happy", "song": False, "motion": ""})
        eng, vidu, _, _, _ = self.make(root, llm=llm, streaming_tts=True)
        started = eng.start(request_id="req-close", client_id="page")
        sid = started["session_id"]
        res = eng.turn(
            {"kind": "closing", "events": [], "reason": "下播收尾"},
            {"themeTitle": "万物就业事务所", "mainline": "给雨伞找工作", "farewell": "谢谢大家，下次再见！"},
            session_id=sid, request_id="req-close-t", turn_id="t-close",
        )
        self.assertTrue(res["ok"], res)
        self.assertEqual(res["action"], "自然地面向镜头挥挥手")
        self.assertEqual(res.get("action_source"), "action_key")
        self.assertIn("下播收尾", llm.calls[0][-1]["content"])
        self.assertFalse(res["song"])
        self.assertTrue(wait_until(lambda: eng.snapshot(private=True)["turns"] == 1, 2.0, 0.01))
        eng.stop("done", session_id=sid)

    def test_idle_topic_kind_prompt_direction_and_selected_idle_action(self):
        root = self.new_root()
        llm = FakeLLM(reply={"say": "趁着这会儿，咱们来聊聊：圣诞礼物里你最想收到什么？", "action_decision": "execute", "action": "idle", "emotion": "happy", "song": False, "motion": ""})
        eng, vidu, _, _, _ = self.make(root, llm=llm, streaming_tts=True)
        started = eng.start(request_id="req-idle", client_id="page")
        sid = started["session_id"]
        res = eng.turn(
            {"kind": "idle_topic", "events": [], "direction": "圣诞礼物里最想收到和最不想要的东西", "reason": "冷场自启话题"},
            {"themeTitle": "圣诞节选礼物", "mainline": "聊圣诞礼物", "queue": "礼物心愿"},
            session_id=sid, request_id="req-idle-t", turn_id="t-idle",
        )
        self.assertTrue(res["ok"], res)
        self.assertEqual(res.get("action_source"), "action_key")
        self.assertEqual(res["action"], "自然看向镜头，表情放松")
        prompt = llm.calls[0][-1]["content"]
        self.assertIn("冷场自启话题", prompt)
        self.assertIn("圣诞礼物里最想收到和最不想要的东西", prompt)
        self.assertTrue(wait_until(lambda: eng.snapshot(private=True)["turns"] == 1, 2.0, 0.01))
        eng.stop("done", session_id=sid)

    def test_opening_uses_persona_and_scrubs_internal_admin_terms(self):
        root = self.new_root()
        llm = FakeLLM(reply={"say": "欢迎来到节目！这顶帽子得等管理员换参考图才能摘下来。", "action": "none", "emotion": "happy", "song": False, "motion": "", "gesture": ""})
        eng, vidu, _, _, _ = self.make(root, llm=llm, streaming_tts=True)
        started = eng.start(request_id="req-persona", client_id="page")
        sid = started["session_id"]
        cfg = {"personality": "你是《六七事务所》的主持人，活泼幽默。", "style": "口语", "redLines": "不要泄露内部信息", "paidRules": "",
               "themeTitle": "圣诞节选礼物", "mainline": "聊圣诞礼物", "queue": "", "opening": "欢迎大家来到《万物就业事务所》", "transition": "", "farewell": ""}
        res = eng.turn({"kind": "opening", "events": []}, cfg, session_id=sid, request_id="req-persona-t", turn_id="t-persona")
        self.assertTrue(res["ok"], res)
        self.assertNotIn("管理员", res["say"])
        self.assertNotIn("参考图", res["say"])
        prompt = llm.calls[0][-1]["content"]
        self.assertIn("六七事务所", prompt)
        self.assertIn("以当前人格设定与主题为准", prompt)
        self.assertNotIn("你是《万物就业事务所》的直播主持人", llm.calls[0][0]["content"])
        self.assertIn("不要向观众提及管理员", llm.calls[0][0]["content"])
        log_txt = (root / "rec" / "live_mvp.jsonl").read_text(encoding="utf-8")
        self.assertIn("say_sanitized_internal_terms", log_txt)
        self.assertTrue(wait_until(lambda: eng.snapshot(private=True)["turns"] == 1, 2.0, 0.01))
        eng.stop("done", session_id=sid)

    def test_motion_d_vs_coordinated_orange_scene(self):
        for enabled in (False, True):
            reply = dict(say="妈妈给你安排了车厢水果摊。", gesture="laugh_cover",
                         emotion="happy", action_decision="execute", action="none", motion="", song=False)
            eng, vidu, llm, tts, root = self.make(streaming_tts=True, thinking_action=True,
                                                  llm=FakeLLM(reply=reply))
            sid = eng.start(request_id="start", client_id="page",
                            gesture_profile="closeup_emotional_female",
                            show_config={"coordinateMotions": enabled})["session_id"]
            def idle(text):
                return eng.control_action(text, session_id=sid, client_id="page", idle=True,
                                          created_ms=int(time.time()*1000))
            self.assertTrue(idle("自然偏头，目光向侧面停留片刻")["sent"])
            self.assertTrue(idle("上半身向镜头前倾，低头看向屏幕左下方")["sent"])
            res = eng.turn(dict(kind="normal", events=[dict(speaker="阿左",text="我妈塞了三袋橘子")]),
                           {}, session_id=sid, request_id="talk", turn_id="first")
            self.assertTrue(res["ok"], res)
            self.assertTrue(wait_until(lambda: eng.snapshot(private=True)["turns"] == 1))
            self.assertTrue(eng.stop("done", session_id=sid)["ended"])
            motions = [r for r in map(json.loads,(root/"rec/live_mvp.jsonl").read_text().splitlines())
                       if r["event"] == "motion_decision"]
            self.assertEqual([m["source"] for m in motions], ["idle","idle","thinking","reply"])
            self.assertEqual([m["family"] for m in motions], ["glance","lean","lean","cover"])
            self.assertEqual(motions[2]["reason"], "repeat" if enabled else "allowed")
            self.assertEqual(motions[2]["previous"], 2 if enabled else None)
            self.assertEqual(motions[-1]["status"], "sent")
            self.assertEqual(sum(f["frame"].get("type")==9 for f in vidu.frames), 3 if enabled else 4)
            self.assertEqual(len(llm.calls),1)

    def test_idle_stale_busy_failure_manual_and_session_isolation(self):
        eng, vidu, llm, _, _ = self.make(thinking_action=False)
        def start(n):
            return eng.start(request_id="start"+n, client_id="page",
                             show_config={"coordinateMotions":True})["session_id"]
        sid = start("1")
        def idle(age=0):
            return eng.control_action("上身前倾", session_id=sid, client_id="page", idle=True,
                                      created_ms=int(time.time()*1000)-age)
        self.assertEqual(idle(2000)["reason"],"expired")
        eng._session.ws.send_error = OSError("offline")
        with self.assertRaises(LiveError):
            idle()
        eng._session.ws.send_error = None
        self.assertTrue(idle()["sent"])
        self.assertEqual(idle()["reason"], "repeat")
        self.assertTrue(eng.control_action("上身前倾",session_id=sid,client_id="page")["sent"])
        during = []
        llm.on_chat = lambda *_: during.append(idle()["reason"])
        eng.turn(dict(kind="normal",events=[dict(speaker="小雨",text="打个招呼吧")]),{},
                 session_id=sid,request_id="r1",turn_id="t1")
        self.assertEqual(during, ["busy"])
        self.assertTrue(eng.stop("done",session_id=sid)["ended"])
        sid = start("2")
        self.assertTrue(idle()["sent"])

    def test_motion_concurrent_idle_only_commits_one(self):
        eng, vidu, _, _, _ = self.make()
        sid = eng.start(request_id="start", client_id="page",
                        show_config={"coordinateMotions":True})["session_id"]
        barrier = threading.Barrier(4)
        def send(_):
            barrier.wait(timeout=2)
            return eng.control_action("偏头看弹幕", idle=True, session_id=sid,
                                      client_id="page",created_ms=int(time.time()*1000))
        with concurrent.futures.ThreadPoolExecutor(max_workers=4) as pool:
            rows = list(pool.map(send,range(4)))
        self.assertEqual(sum(r["sent"] for r in rows),1)
        self.assertEqual(sum(r.get("reason")=="repeat" for r in rows),3)
        self.assertEqual(sum(f["frame"].get("type")==9 for f in vidu.frames),1)

    def test_motion_window_uses_success_time_and_protects_user_gestures(self):
        from motion_scheduler import MotionScheduler
        s = MotionScheduler(True)
        first=s.request("manual","上半身前倾")
        s.commit(first, 20)
        for source in ("reply","manual"):
            self.assertFalse(s.skip_reason(s.request(source,"上半身前倾"),21,busy=True))
        fresh=s.request("thinking","向镜头前倾")
        self.assertEqual(s.skip_reason(fresh,22.105,busy=False),"repeat")
        self.assertEqual(fresh.gap,2.105)
        self.assertFalse(s.skip_reason(s.request("thinking","向镜头前倾"),24,busy=False))
        self.assertFalse(s.skip_reason(s.request("thinking","偏头"),21,busy=False))

    def test_thinking_action_before_llm_keeps_avatar_moving(self):
        root = self.new_root()
        llm = FakeLLM(reply={"say": "让我想想怎么回答你。", "action": "none", "emotion": "thinking", "song": False, "motion": "", "gesture": ""})
        tts = FakeTTS(pcm_bytes=4800)
        eng, vidu, _, _, _ = self.make(root, llm=llm, tts=tts, streaming_tts=True, thinking_action=True)
        started = eng.start(request_id="req-think", client_id="page")
        sid = started["session_id"]
        res = eng.turn({"kind": "normal", "events": [{"speaker": "甲", "text": "你怎么看？", "kind": "normal"}]}, {},
                       session_id=sid, request_id="req-think-t", turn_id="t-think")
        self.assertTrue(res["ok"], res)
        self.assertTrue(wait_until(lambda: eng.snapshot(private=True)["turns"] == 1, 2.0, 0.01))
        frames = [f["frame"] for f in vidu.frames if f["live_id"] == started["live_id"] and f["frame"].get("type") == 9]
        self.assertTrue(frames, "type9 sent")
        self.assertIn("思考", frames[0]["payload"]["text_msg"]["content"])
        self.assertNotIn("歪", frames[0]["payload"]["text_msg"]["content"])
        self.assertEqual(len(frames), 1, "思考动作与本轮表达动作相互独立")
        log_txt = (root / "rec" / "live_mvp.jsonl").read_text(encoding="utf-8")
        self.assertIn("thinking_action_sent", log_txt)
        eng.stop("done", session_id=sid)

    def test_deferred_motion_needs_a_pending_reply_and_cannot_outlive_it(self):
        eng, vidu, llm, _, _ = self.make(streaming_tts=True, thinking_action=True)
        sid = eng.start(request_id="wait", client_id="page")["session_id"]
        session = eng._session
        session.last_playback = {"ended_mono": eng._clock()}
        focus = dict(kind="normal", events=[dict(speaker="小雨", text="车还没到，外婆已经站外等了")])
        timers = []
        def capture(delay, fn, args, kwargs):
            timers.append((delay, lambda: fn(*args, **kwargs)))
            return unittest.mock.Mock()
        def finish_wait(*_):
            self.assertTrue(timers)
            session.last_playback["ended_mono"] -= 2
            timers[0][1]()
        llm.on_chat = finish_wait
        with patch("live_pipeline.threading.Timer", side_effect=capture):
            res = eng.turn(focus, {}, session_id=sid, request_id="r1", turn_id="t1")
        self.assertTrue(res["ok"], res)
        self.assertTrue(wait_until(lambda: eng.snapshot(private=True)["turns"] == 1))
        self.assertGreater(timers[0][0], 0)
        session.last_wait_motion = None
        timers[0][1]()
        frames = [f["frame"]["payload"]["text_msg"]["content"] for f in vidu.frames
                  if f["frame"].get("type") == 9 and f["frame"]["payload"]["text_msg"]["msg_id"].startswith("thinking-")]
        self.assertEqual(len(frames), 1)
        self.assertIn("前倾", frames[0])
        self.assertTrue(eng.stop("done", session_id=sid)["ended"])

    def test_steady_chat_pcm_limits_outliers_and_skips_unreliable_samples(self):
        from qwen_tts import steady_chat_pcm
        line = "今天到站的时候妈妈已经等在门口了" * 2
        for secs, low, high in [(5, .9, .99), (8, 1, 1), (12, 1.01, 1.08)]:
            raw = bytes(48000 * secs)
            out, factor = steady_chat_pcm(line, raw)
            self.assertTrue(low <= factor <= high, factor)
            self.assertAlmostEqual(len(out) * factor / len(raw), 1, delta=.02)
        for text in ("行", line + "123", line + "…", line + "A"):
            self.assertEqual(steady_chat_pcm(text, raw), (raw, 1))
        with patch("qwen_tts.subprocess.run", side_effect=OSError):
            self.assertEqual(steady_chat_pcm(line, raw), (raw, 1))

    def test_conflicting_actions_do_not_disable_chat_prosody_or_allow_laughter(self):
        from types import SimpleNamespace
        from live_pipeline import _tone_plan
        part = SimpleNamespace(say="那三袋只是入门。", motion="", report={})
        ctx = SimpleNamespace(tone_mode="mixed", config=dict(naturalChat=True), first=part, provider="qwen",
                              focus=dict(kind="normal", events=[dict(text="还有一袋")]))
        parsed = dict(action_sanitized=True, action_decision="none", emotion="amused", tone="playful", laugh=True)
        for reason in ("decision_conflict", "multiple_targets"):
            plan = _tone_plan(ctx, part, parsed, action_source=reason)
            self.assertEqual(plan, dict(mode="instruction", tone="playful", laugh=False))
            self.assertEqual(_tone_plan(ctx, part, parsed, action_source=reason, replaced=True)["mode"], "off")
            for decision in ("cancel", "decline"):
                self.assertEqual(_tone_plan(ctx, part, dict(parsed, action_decision=decision),
                                            action_source=reason)["mode"], "off")
        ctx.focus["events"][0]["text"] = "我现在特别难过"
        self.assertEqual(_tone_plan(ctx, part, parsed, action_source="cooldown")["reason"], "serious_context")

    def test_repeated_gesture_cooldown_preserves_chat_tone_without_repeating_laugh(self):
        line = "那三袋只是入门，第四袋才是正主。"
        reply = dict(say=line, action_decision="execute", gesture="laugh_cover",
                     tone="playful", emotion="amused", laugh=True)
        eng, _, _, tts, _ = self.make(llm=FakeLLM(reply=reply), streaming_tts=True, thinking_action=False)
        sid = eng.start(request_id="s", client_id="p")["session_id"]
        eng._session.gesture_last["laugh_cover"] = eng._clock()
        with patch("live_pipeline.VOICE_MANAGER.active_provider", return_value="qwen"):
            res = eng.turn(dict(kind="normal", events=[dict(speaker="阿左", text="还有一袋忘拿了")]),
                           dict(toneMode="mixed", naturalChat=True), session_id=sid, request_id="r", turn_id="t")
            self.assertTrue(res["ok"], res)
            self.assertTrue(wait_until(lambda: eng.snapshot(private=True)["turns"] == 1))
        self.assertEqual(res["action_source"], "cooldown")
        self.assertIn("笑意", tts.calls[0]["instruction"])
        self.assertEqual(tts.calls[0]["text"], line)
        self.assertTrue(eng.stop("done", session_id=sid)["ended"])

    def test_natural_qwen_combines_short_chat_without_changing_original_mode(self):
        line = "外婆早在站外等了，连车都没有她跑得快。" * 4
        for trial in (True, False):
            eng, _, _, tts, _ = self.make(llm=FakeLLM(reply=dict(say=line, tone="neutral")),
                                          streaming_tts=True, thinking_action=False)
            sid = eng.start(request_id="s", client_id="page")["session_id"]
            with patch("live_pipeline.VOICE_MANAGER.active_provider", return_value="qwen"):
                res = eng.turn(dict(kind="normal", events=[dict(speaker="小雨", text="到站了")]),
                               dict(toneMode="mixed", naturalChat=trial), session_id=sid, request_id="r", turn_id="t")
                self.assertTrue(res["ok"], res)
                self.assertTrue(wait_until(lambda: eng.snapshot(private=True)["turns"] == 1))
            self.assertEqual(len(tts.calls), 1 if trial else 2)
            self.assertEqual("语速自然" in (tts.calls[0].get("instruction") or ""), trial)
            self.assertEqual(res["say"], line)
            self.assertTrue(eng.stop("done", session_id=sid)["ended"])

    def test_thinking_action_skips_within_one_second_after_playback(self):
        root = self.new_root()
        llm = FakeLLM(reply={"say": "一句话。", "action_decision": "none", "action": "none",
                             "emotion": "neutral", "song": False})
        eng, vidu, _, tts, _ = self.make(root, llm=llm, tts=FakeTTS(pcm_bytes=4800),
                                          streaming_tts=True, thinking_action=True,
                                          pcm_chunk_interval=0.002, pcm_tail_chunks=0)
        sid = eng.start(request_id="req-think-skip", client_id="page")["session_id"]
        focus = {"kind": "normal", "events": [{"speaker": "甲", "text": "在吗", "kind": "normal"}]}
        r1 = eng.turn(focus, {}, session_id=sid, request_id="t1", turn_id="t1")
        self.assertTrue(r1["ok"], r1)
        self.assertTrue(wait_until(lambda: (eng.playback_state()["last"] or {}).get("status") == "sent", 1.0, 0.01))
        r2 = eng.turn(focus, {}, session_id=sid, request_id="t2", turn_id="t2")
        self.assertTrue(r2["ok"], r2)
        self.assertTrue(wait_until(lambda: (eng.playback_state()["last"] or {}).get("turn_id") == "t2"
                                   and eng.playback_state()["last"].get("status") == "sent", 1.0, 0.01))
        log_txt = (root / "rec" / "live_mvp.jsonl").read_text(encoding="utf-8")
        self.assertIn("thinking_action_skipped", log_txt)
        self.assertEqual(sum(1 for f in vidu.frames
                             if f["frame"].get("type") == 9 and f["frame"].get("payload", {}).get("text_msg", {}).get("msg_id", "").startswith("thinking-")), 1)
        time.sleep(1.05)
        r3 = eng.turn(focus, {}, session_id=sid, request_id="t3", turn_id="t3")
        self.assertTrue(r3["ok"], r3)
        self.assertTrue(wait_until(lambda: (eng.playback_state()["last"] or {}).get("turn_id") == "t3"
                                   and eng.playback_state()["last"].get("status") == "sent", 1.0, 0.01))
        self.assertEqual(sum(1 for f in vidu.frames
                             if f["frame"].get("type") == 9 and f["frame"].get("payload", {}).get("text_msg", {}).get("msg_id", "").startswith("thinking-")), 2)
        self.assertTrue(eng.stop("done", session_id=sid)["ended"])

    def test_theme_transition_prompt_and_session_archive(self):
        root = self.new_root()
        llm = FakeLLM(reply={"say": "好，礼物先聊到这儿，咱们换个话题：大家平时怎么学英语？", "action": "none", "emotion": "happy", "song": False, "motion": "", "gesture": ""})
        eng, vidu, _, _, _ = self.make(root, llm=llm, streaming_tts=True, thinking_action=False)
        show_config = {"personality": "六七事务所主持人", "themeTitle": "大家平时怎么学英语", "mainline": "学英语方法", "queue": "", "opening": "", "transition": "自然收束礼物话题再切学英语", "farewell": "下次见", "idleAutoTopic": False, "idleDelay": 20}
        started = eng.start(request_id="req-arch", client_id="page", gesture_profile="closeup_emotional_female", show_config=show_config)
        sid = started["session_id"]
        res = eng.turn({"kind": "normal", "events": [{"speaker": "甲", "text": "学英语怎么坚持", "kind": "normal"}],
                        "theme_transition": {"from": "圣诞节选礼物", "to": "大家平时怎么学英语", "duration": 10}},
                       show_config, session_id=sid, request_id="req-arch-t", turn_id="t-arch")
        self.assertTrue(res["ok"], res)
        prompt = llm.calls[0][-1]["content"]
        self.assertIn("【本轮主题切换】", prompt)
        self.assertIn("圣诞节选礼物", prompt)
        self.assertIn("大家平时怎么学英语", prompt)
        self.assertTrue(wait_until(lambda: eng.snapshot(private=True)["turns"] == 1, 2.0, 0.01))
        eng.stop("done", session_id=sid)
        folders = list((root / "rec" / "场次").glob(f"*-{sid}"))
        self.assertTrue(folders, "session archive folder exists")
        meta = json.loads((folders[0] / "session.json").read_text(encoding="utf-8"))
        self.assertEqual(meta["show_config"]["personality"], "六七事务所主持人")
        self.assertEqual(meta["show_config"]["themeTitle"], "大家平时怎么学英语")
        self.assertIn("events.jsonl", [p.name for p in folders[0].iterdir()])
        self.assertIn("summary.md", [p.name for p in folders[0].iterdir()])

    def test_song_capability_never_promises_playback(self):
        root = self.new_root()
        llm = FakeLLM(reply={"say": "行，曲库之后接上再给你唱。", "action": "nod", "emotion": "happy", "song": True})
        eng, vidu, _, _, _ = self.make(root, llm=llm)
        started = eng.start(request_id="req-song", client_id="page")
        sid = started["session_id"]
        res = eng.turn(
            {"kind": "paid", "events": [{"speaker": "可乐", "text": "点首歌", "kind": "paid"}], "song_requested": True}, {},
            session_id=sid, request_id="req-song-t", turn_id="t-song",
        )
        self.assertTrue(res["ok"])
        self.assertFalse(res["song"])
        self.assertFalse(res["song_available"])
        self.assertTrue(res["song_requested"])
        self.assertIn("song_available=false", llm.calls[0][-1]["content"])
        log_txt = (root / "rec" / "live_mvp.jsonl").read_text(encoding="utf-8")
        self.assertIn("song_capability_blocked", log_txt)
        eng.stop("done", session_id=sid)

    def test_interrupt_dedupe_and_send_failure_reports_false(self):
        root = self.new_root()
        eng, vidu, _, _, _ = self.make(root)
        started = eng.start(request_id="req-int", client_id="page")
        sid = started["session_id"]
        lid = started["live_id"]
        r1 = eng.interrupt(session_id=sid, turn_id="voice-1", reason="ptt")
        self.assertTrue(r1["ok"])
        self.assertTrue(r1["type7_sent"])
        self.assertFalse(r1["already_interrupted"])
        r2 = eng.interrupt(session_id=sid, turn_id="voice-1", reason="ptt")
        self.assertTrue(r2["already_interrupted"])
        self.assertFalse(r2["type7_sent"])
        self.assertEqual(sum(1 for f in vidu.frames if f["live_id"] == lid and f["frame"].get("type") == 7), 1)
        # 发送失败时不报告 type7 成功，但本地撤销成立
        ws = vidu.active_ws(lid)
        ws.send_error = ConnectionError("send failed")
        r3 = eng.interrupt(session_id=sid, turn_id="voice-2", reason="ptt")
        self.assertFalse(r3["ok"])
        self.assertFalse(r3["type7_sent"])
        self.assertTrue(r3["local_revoked"])
        log_txt = (root / "rec" / "live_mvp.jsonl").read_text(encoding="utf-8")
        self.assertIn("ws_send_error", log_txt)
        ws.send_error = None
        # 旧 session 的打断无效
        stale = eng.interrupt(session_id="stale-session", turn_id="voice-3")
        self.assertTrue(stale["stale"])
        self.assertFalse(stale["type7_sent"])
        eng.stop("done", session_id=sid)

    def test_ptt_interrupt_immediately_preempts_blocked_turn(self):
        root = self.new_root()
        llm = FakeLLM()
        old_block = threading.Event()
        old_entered = threading.Event()

        def on_chat(fake, messages):
            last = messages[-1]["content"]
            if "OLD-BLOCK" in last:
                old_entered.set()
                old_block.wait(3.0)

        llm.on_chat = on_chat
        def reply(fake, messages):
            if "OLD-BLOCK" in messages[-1]["content"]:
                return dict(say="旧台词不应出现", action_decision="execute", action="wave")
            return dict(say="语音回复完成", action_decision="cancel", action="none")

        llm.reply_fn = reply
        eng, vidu, _, tts, _ = self.make(root, llm=llm, turn_wait_seconds=1.0)
        started = eng.start(request_id="req-ptt", client_id="page")
        sid = started["session_id"]
        lid = started["live_id"]
        old_box = {}
        old_thread = threading.Thread(target=lambda: old_box.setdefault("res", eng.turn(
            {"kind": "normal", "events": [{"speaker": "a", "text": "OLD-BLOCK"}]}, {},
            session_id=sid, request_id="old-req", turn_id="old-turn",
        )), daemon=True)
        old_thread.start()
        self.assertTrue(old_entered.wait(1.0))
        intr = eng.interrupt(session_id=sid, turn_id="voice-turn", reason="ptt")
        self.assertTrue(intr["ok"])
        self.assertTrue(intr["type7_sent"])
        # 旧 LLM 仍阻塞时，新语音轮可立即进入并完成，不排在旧 _turn_lock 后
        t0 = time.monotonic()
        voice = eng.turn(
            {"kind": "voice", "events": [{"speaker": "主人", "text": "先等等，店里卖的是纸花"}]}, {},
            session_id=sid, request_id="voice-req", turn_id="voice-turn", interrupt=True, wait_timeout_s=1.0,
        )
        elapsed = time.monotonic() - t0
        self.assertTrue(voice["ok"], voice)
        self.assertEqual(voice["say"], "语音回复完成")
        self.assertLess(elapsed, 0.8)
        self.assertEqual(sum(1 for f in vidu.frames if f["frame"].get("type") == 7), 1)
        self.assertTrue(wait_until(lambda: eng.snapshot(private=True)["turns"] == 1, 1.0, 0.01))
        old_block.set()
        old_thread.join(timeout=1.5)
        self.assertFalse(old_thread.is_alive())
        self.assertFalse(old_box.get("res", {}).get("ok"))
        self.assertTrue(old_box["res"].get("interrupted"))
        snap = eng.snapshot(private=True)
        self.assertEqual(snap["turns"], 1)
        self.assertEqual(snap["history_len"], 2)
        self.assertNotIn("旧台词不应出现", json.dumps(snap["last_turn"], ensure_ascii=False))
        texts = [f["frame"].get("payload", {}).get("text_msg", {}).get("content") for f in vidu.frames if f["frame"].get("type") == 10]
        self.assertIn("语音回复完成", texts)
        self.assertNotIn("旧台词不应出现", texts)
        self.assertFalse(any(f["frame"].get("type") == 9 for f in vidu.frames))
        eng.stop("done", session_id=sid)

    def test_tts_failure_does_not_send_or_write_history_unplayed(self):
        root = self.new_root()
        tts = FakeTTS()
        tts.error = TimeoutError("tts timeout")
        eng, vidu, _, _, _ = self.make(root, tts=tts)
        started = eng.start(request_id="req-ttsfail", client_id="page")
        sid = started["session_id"]
        res = eng.turn({"kind": "normal", "events": [{"speaker": "a", "text": "hi"}]}, {}, session_id=sid, request_id="t1", turn_id="t1")
        self.assertFalse(res["ok"])
        self.assertIn("TimeoutError", res["error"])
        self.assertEqual(eng.snapshot(private=True)["turns"], 0)
        self.assertEqual(eng.snapshot(private=True)["history_len"], 0)
        self.assertFalse(any(f["frame"].get("type") in (9, 10) for f in vidu.frames))
        eng.stop("done", session_id=sid)

    def test_tts_retention_cleans_old_outputs(self):
        root = self.new_root()
        eng, vidu, _, _, _ = self.make(root)
        old = root / "tts" / "qwen-old.pcm"
        old.write_bytes(b"\x00\x00")
        os.utime(old, (time.time() - 48 * 3600, time.time() - 48 * 3600))
        started = eng.start(request_id="req-ret", client_id="page")
        eng.turn({"kind": "normal", "events": [{"speaker": "a", "text": "hi"}]}, {}, session_id=started["session_id"], request_id="t", turn_id="t")
        self.assertFalse(old.exists())
        eng.stop("done", session_id=started["session_id"])


class C1InterleavingTests(EngineTestBase):
    """停 A 开 B，A 在排队/LLM/TTS/发包/尾包回写处暂停后释放：B 零污染，20 轮交替次序。"""

    def _run_round(self, rnd: int, stage: str, order: int):
        root = self.new_root()
        vidu = FakeVidu()
        llm = FakeLLM()
        tts = FakeTTS()
        release = threading.Event()
        entered = threading.Event()
        stage_box = {"send_kind": None}

        def wait_release(_timeout=3.0):
            entered.set()
            release.wait(_timeout)

        def on_chat(fake, messages):
            last = messages[-1]["content"]
            if "A-BLOCK" in last and stage in ("llm", "queue"):
                wait_release()

        def on_tts(fake, text, idx):
            if "A-BLOCK" in text and stage == "tts":
                wait_release()

        def on_ws_json(ws, msg):
            if ws.live_id == stage_box.get("live_a") and msg.get("type") in (9, 10):
                if stage == "send_action" and msg.get("type") == 9:
                    wait_release()
                elif stage == "send_text" and msg.get("type") == 10:
                    wait_release()

        def on_ws_bin(ws, data):
            if ws.live_id == stage_box.get("live_a") and stage in ("pcm_send", "history_tail"):
                # 最后一包前暂停，覆盖发包中与被停后尾包/回写路径
                if stage == "pcm_send" or (stage == "history_tail" and entered.is_set() is False):
                    if stage == "pcm_send":
                        wait_release()
                    else:
                        # 允许第一包通过，暂停第二包
                        if len(ws.sent_binary) >= 1:
                            wait_release()

        llm.on_chat = on_chat
        llm.reply_fn = lambda fake, messages: {
            "say": "A-BLOCK-SAY" if "A-BLOCK" in messages[-1]["content"] else "B-OK-SAY",
            "action_decision": "execute",
            "action": "wave" if "A-BLOCK" in messages[-1]["content"] else "nod",
            "emotion": "happy", "song": False,
        }
        tts.on_tts = on_tts
        vidu.on_ws_send_json = on_ws_json
        vidu.on_ws_send_binary = on_ws_bin
        eng, _, _, _, _ = self.make(
            root, vidu=vidu, llm=llm, tts=tts,
            pcm_chunk_interval=0.002, pcm_tail_chunks=1,
            stop_confirm_seconds=0.5, stop_wait_seconds=1.8,
        )
        A = eng.start(request_id=f"A-{rnd}", client_id="pageA")
        sid_a, lid_a = A["session_id"], A["live_id"]
        stage_box["live_a"] = lid_a
        old_box = {}
        old_threads = []
        # 排队/LLM/TTS/发包等阶段：A 的旧回合先进入并卡住
        old_threads.append(threading.Thread(target=lambda: old_box.setdefault("a1", eng.turn(
            {"kind": "normal", "events": [{"speaker": "甲", "text": "A-BLOCK"}]}, {},
            session_id=sid_a, request_id=f"a1-{rnd}", turn_id=f"a1-{rnd}", wait_timeout_s=3.0,
        )), daemon=True))
        old_threads[-1].start()
        if stage == "queue":
            self.assertTrue(entered.wait(1.5))
            qbox = {}
            tq = threading.Thread(target=lambda: qbox.setdefault("a2", eng.turn(
                {"kind": "paid", "events": [{"speaker": "乙", "text": "A-QUEUED"}]}, {},
                session_id=sid_a, request_id=f"a2-{rnd}", turn_id=f"a2-{rnd}", wait_timeout_s=3.0,
            )), daemon=True)
            tq.start()
            old_threads.append(tq)
            time.sleep(0.02)
        else:
            self.assertTrue(entered.wait(1.5), f"stage {stage} blocker never entered")
        # 停 A
        stop_a = eng.stop("switch_to_B", session_id=sid_a)
        self.assertTrue(stop_a["ended"], stop_a)
        # 开 B
        B = eng.start(request_id=f"B-{rnd}", client_id="pageB")
        sid_b, lid_b = B["session_id"], B["live_id"]
        self.assertNotEqual(sid_a, sid_b)
        self.assertNotEqual(lid_a, lid_b)
        # 旧页面控制请求/旧 stop/旧 interrupt/旧 heartbeat 不伤 B
        if rnd % 4 == 0:
            old_stop = eng.stop("old_beacon", session_id=sid_a, target_request_id=f"A-{rnd}")
            self.assertTrue(old_stop.get("stale"))
            old_int = eng.interrupt(session_id=sid_a, turn_id=f"a1-{rnd}")
            self.assertTrue(old_int.get("stale"))
            old_hb = eng.heartbeat(session_id=sid_a, client_id="pageA")
            self.assertTrue(old_hb.get("stale"))
            self.assertFalse(old_hb["lease_updated"])
            self.assertEqual(eng.snapshot(private=True)["session_id"], sid_b)
            with self.assertRaises(LiveError):
                eng.turn({"kind": "normal", "events": [{"speaker": "甲", "text": "A-BLOCK"}]}, {}, session_id=sid_a, request_id=f"a-older-{rnd}", turn_id=f"a-older-{rnd}")
        # 交替到达次序：0=先让 B 完成再释放 A；1=先释放 A 再让 B 发一轮
        if order == 1:
            release.set()
            time.sleep(0.05)
            if old_threads[0].is_alive():
                old_threads[0].join(timeout=1.0)
        b_turn = eng.turn(
            {"kind": "normal", "events": [{"speaker": "丙", "text": "B-OK"}]}, {},
            session_id=sid_b, request_id=f"b1-{rnd}", turn_id=f"b1-{rnd}", wait_timeout_s=2.0,
        )
        self.assertTrue(b_turn["ok"], b_turn)
        self.assertEqual(b_turn["say"], "B-OK-SAY")
        self.assertTrue(wait_until(lambda: eng.snapshot(private=True)["turns"] == 1, 1.5, 0.01))
        frames_b_before = len([f for f in vidu.frames if f["live_id"] == lid_b])
        bin_b_before = len([f for f in vidu.binary_frames if f["live_id"] == lid_b])
        if order == 0:
            release.set()
        # 等待旧 A 线程收尾（旧任务被释放后必须在下一次校验处自弃）
        for th in old_threads:
            th.join(timeout=1.2)
            self.assertFalse(th.is_alive(), f"old thread hung stage={stage}")
        time.sleep(0.05)
        # B 的帧/二进制/历史/计费/连接零污染
        frames_b_after = [f for f in vidu.frames if f["live_id"] == lid_b]
        bin_b_after = [f for f in vidu.binary_frames if f["live_id"] == lid_b]
        self.assertEqual(len([f for f in vidu.frames if f["live_id"] == lid_b]), frames_b_before)
        self.assertEqual(len([f for f in vidu.binary_frames if f["live_id"] == lid_b]), bin_b_before)
        for f in frames_b_after:
            frame = f["frame"]
            self.assertNotEqual(f["live_id"], lid_a)
            payload_txt = json.dumps(frame.get("payload", {}), ensure_ascii=False)
            self.assertNotIn("A-BLOCK-SAY", payload_txt)
            self.assertNotIn("A-BLOCK", payload_txt)
            self.assertNotIn("A-QUEUED", payload_txt)
            self.assertNotEqual(frame.get("type"), 5)  # B 尚未停止，不应有误挂断
        snap_b = eng.snapshot(private=True)
        self.assertEqual(snap_b["state"], "active")
        self.assertEqual(snap_b["session_id"], sid_b)
        self.assertEqual(snap_b["live_id"], lid_b)
        self.assertTrue(snap_b["active"])
        self.assertEqual(snap_b["turns"], 1)
        self.assertEqual(snap_b["history_len"], 2)
        self.assertNotIn("A-BLOCK-SAY", json.dumps(snap_b["last_turn"], ensure_ascii=False))
        self.assertNotIn("A-BLOCK", json.dumps(snap_b["last_turn"], ensure_ascii=False))
        # B 的 WS 未被关闭，A 的 WS 已关闭
        ws_b = [w for w in vidu.ws_connections if w.live_id == lid_b]
        ws_a = [w for w in vidu.ws_connections if w.live_id == lid_a]
        self.assertTrue(all(not w.closed for w in ws_b))
        self.assertTrue(all(w.closed for w in ws_a))
        # A 旧任务没有向 B 写入/关停；A 自身的旧帧若发生也只能在 A 的连接上，不能出现 B 的旧内容
        old_res = old_box.get("a1") or {}
        if old_res:
            self.assertFalse(old_res.get("ok") and old_res.get("say") == "A-BLOCK-SAY" and stage in ("llm", "tts", "queue"))
        if stage == "queue":
            self.assertTrue((qbox.get("a2") or {}).get("interrupted") or (qbox.get("a2") or {}).get("ok") is False)
        # 收尾 B
        stop_b = eng.stop("round_end", session_id=sid_b)
        self.assertTrue(stop_b["ended"])
        self.assertEqual(sum(1 for f in vidu.frames if f["live_id"] == lid_b and f["frame"].get("type") == 5), 1)
        self.assertTrue(wait_until(lambda: not thread_names(), 0.6, 0.01))

    def test_C1_20_rounds_cross_session_interleaving(self):
        stages = ["queue", "llm", "tts", "send_action", "send_text", "pcm_send", "history_tail"]
        for i in range(20):
            stage = stages[i % len(stages)]
            order = i % 2
            with self.subTest(round=i, stage=stage, order=order):
                self._run_round(i, stage, order)


if __name__ == "__main__":
    unittest.main(verbosity=2)
