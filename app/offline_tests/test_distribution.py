"""发行版的配置、会话核对与本地服务边界。所有数据均来自临时目录。"""
import json
import stat
import sys
import tempfile
import threading
import unittest
import urllib.error
import urllib.request
from pathlib import Path
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parent))
from fake_providers import ensure_isolated_env, install_network_guard

ensure_isolated_env()
install_network_guard()

import console_server
import live_pipeline as lp


class DistributionTests(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.tmp = Path(directory.name)
        self.engine = lp.LiveEngine(
            cache_root=self.tmp, record_dir=self.tmp / "logs",
            image_file=self.tmp / "missing.png", deepseek_key=self.tmp / "missing.key",
            tts_key=self.tmp / "missing.tts", voice_file=self.tmp / "voice.txt",
        )

    def test_missing_credentials_do_not_create_or_lock_session(self):
        with patch.object(lp, "create_session") as create:
            with self.assertRaises(lp.LiveError) as exc:
                self.engine.start()
        self.assertEqual(exc.exception.code, "preflight")
        self.assertFalse(create.called)
        self.assertFalse((self.tmp / "live_pending.json").exists())
        self.assertEqual(self.engine.snapshot()["state"], "idle")

    def test_query_rejects_other_session_even_if_ended(self):
        self.engine._get_live_fn = lambda *a, **k: (200, {"live": {"id": "other", "status": "ended"}})
        result = self.engine._query_remote("original")
        self.assertFalse(result["valid"])
        self.assertEqual(result["error"], "live_id_mismatch")

    def test_local_abandonment_does_not_report_remote_ended(self):
        with self.engine._lock:
            self.engine._pending = self.engine._new_pending("id", "", "unknown", status="unknown")
            self.engine._state = "pending"
            self.engine._persist_pending_locked()
        result = self.engine.abandon_unconfirmed_creation()
        self.assertTrue(result["abandoned"])
        self.assertEqual(result["state"], "idle")
        self.assertNotEqual(result["status"], "ended")

    def test_http_only_injects_rtc_on_the_local_server(self):
        server = console_server.create_server("127.0.0.1", 0, engine=self.engine)
        self.addCleanup(server.server_close)
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        self.addCleanup(thread.join, 1)
        self.addCleanup(server.shutdown)
        base = f"http://127.0.0.1:{server.server_port}"
        opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
        self.assertNotIn("aliyun-rtc-sdk.js", (console_server.HERE / "console.html").read_text())
        with opener.open(base + "/console.html", timeout=3) as resp:
            self.assertIn(b"aliyun-rtc-sdk.js", resp.read())
        req = urllib.request.Request(base + "/api/vidu/stop", data=b"", headers={"Origin": "https://example.invalid"})
        with self.assertRaises(urllib.error.HTTPError) as exc:
            opener.open(req, timeout=3)
        self.assertEqual(exc.exception.code, 403)

    def test_saving_development_key_replaces_link_only(self):
        original = self.tmp / "stable.key"
        original.write_text("dummy-stable-value")
        development = self.tmp / "development.key"
        development.symlink_to(original)
        files = dict(self.engine._service_key_files(), vidu=development)
        with patch.object(self.engine, "_service_key_files", return_value=files):
            self.engine.save_service_key("vidu", "dummy-development-value")
        self.assertFalse(development.is_symlink())
        self.assertEqual(original.read_text(), "dummy-stable-value")
        self.assertEqual(development.read_text().strip(), "dummy-development-value")
        self.assertEqual(stat.S_IMODE(development.stat().st_mode), 0o600)

    def test_settings_saves_keys_without_returning_them(self):
        files = {name: self.tmp / "keys" / name for name in ("vidu", "deepseek", "dashscope", "volc")}
        server = console_server.create_server("127.0.0.1", 0, engine=self.engine)
        self.addCleanup(server.server_close)
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        self.addCleanup(thread.join, 1)
        self.addCleanup(server.shutdown)
        base = f"http://127.0.0.1:{server.server_port}"
        opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
        token = {"X-Console-Token": console_server.LOCAL_TOKEN}
        test_key = "test-only-settings-key"

        def request(body=None, headers=None):
            data = json.dumps(body).encode() if body is not None else None
            req = urllib.request.Request(base + "/api/settings", data=data, headers=headers or {})
            with opener.open(req, timeout=3) as response:
                raw = response.read()
                self.assertNotIn(test_key.encode(), raw)
                return json.loads(raw)

        with patch.object(self.engine, "_service_key_files", return_value=files):
            with opener.open(base + "/settings.html", timeout=3) as response:
                page = response.read()
                self.assertNotIn(b"aliyun-rtc-sdk.js", page)
                self.assertIn(b"connect-src 'self'", response.headers["Content-Security-Policy"].encode())
            with self.assertRaises(urllib.error.HTTPError) as denied:
                request({"service": "vidu", "key": test_key})
            self.assertEqual(denied.exception.code, 401)
            self.assertFalse(files["vidu"].exists())
            with self.assertRaises(urllib.error.HTTPError) as cross_origin:
                request({"service": "vidu", "key": test_key}, {**token, "Origin": "https://example.invalid"})
            self.assertEqual(cross_origin.exception.code, 403)
            with self.assertRaises(urllib.error.HTTPError) as invalid:
                request({"service": "../other", "key": test_key}, token)
            self.assertEqual(invalid.exception.code, 400)
            result = request({"service": "vidu", "key": "Token " + test_key}, token)
            self.assertTrue(result["keys"]["vidu"])
            self.assertEqual(files["vidu"].read_text().strip(), test_key)
            self.assertEqual(stat.S_IMODE(files["vidu"].stat().st_mode), 0o600)
            self.assertTrue(request(headers=token)["keys"]["vidu"])
            with self.engine._lock:
                self.engine._state = "starting"
            with self.assertRaises(urllib.error.HTTPError) as busy:
                request({"service": "vidu", "key": "other-test-key"}, token)
            self.assertEqual(busy.exception.code, 409)
            self.assertEqual(files["vidu"].read_text().strip(), test_key)
