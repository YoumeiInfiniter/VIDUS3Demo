#!/usr/bin/env python3
"""ASR/TTS 适配器离线保护测试：空转写/超时/时长/体积/供应商超时参数，全程假对象。"""
from __future__ import annotations

import base64
import json
import os
import subprocess
import sys
import tempfile
import threading
import time
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
from fake_providers import ensure_isolated_env, install_network_guard

ensure_isolated_env()
install_network_guard()

import asr_omni  # noqa: E402
import qwen_tts
import voice_manager
import volc_tts  # noqa: E402


class AsrTests(unittest.TestCase):
    def setUp(self):
        self.tmp = Path(tempfile.mkdtemp(prefix="v01-asr-"))
        self.audio = self.tmp / "a.webm"
        self.audio.write_bytes(b"fake audio")
        self.key = self.tmp / "key"
        self.key.write_text("test-key-not-real", encoding="utf-8")
        self.old_to_pcm = asr_omni._to_pcm16k
        self.old_conv = asr_omni.OmniRealtimeConversation
        self.old_run = asr_omni.subprocess.run

    def tearDown(self):
        asr_omni._to_pcm16k = self.old_to_pcm
        asr_omni.OmniRealtimeConversation = self.old_conv
        asr_omni.subprocess.run = self.old_run

    def _install_fake_conv(self, events_on_commit):
        class FakeConv:
            def __init__(self, model, callback, url, api_key):
                self.callback = callback
                self.closed = False
            def connect(self):
                return None
            def update_session(self, **kwargs):
                return None
            def append_audio(self, b64):
                return None
            def commit(self):
                for ev in events_on_commit:
                    if ev == "__close__":
                        self.callback.on_close(1006, "closed before completed")
                    else:
                        self.callback.on_event(ev)
            def close(self):
                self.closed = True
        asr_omni.OmniRealtimeConversation = FakeConv

    def _fake_pcm(self, duration=0.5):
        def _to(source, target, *, timeout_s=10.0):
            target.write_bytes(b"\x00\x00" * int(16000 * duration))
            return duration
        asr_omni._to_pcm16k = _to

    def test_asr_completed_empty_is_error_not_success(self):
        self._fake_pcm()
        self._install_fake_conv([{"type": "conversation.item.input_audio_transcription.completed", "transcript": "   "}])
        with self.assertRaises(RuntimeError) as cm:
            asr_omni.transcribe_file(self.audio, key_file=self.key, timeout_s=1.0)
        self.assertIn("empty transcript", str(cm.exception))

    def test_asr_before_completed_is_error(self):
        self._fake_pcm()
        self._install_fake_conv([{"type": "session.created"}, "__close__"])
        with self.assertRaises(RuntimeError) as cm:
            asr_omni.transcribe_file(self.audio, key_file=self.key, timeout_s=1.0)
        self.assertIn("no transcription", str(cm.exception))

    def test_asr_ok_only_uses_completed_transcript(self):
        self._fake_pcm(duration=0.25)
        self._install_fake_conv([
            {"type": "conversation.item.input_audio_transcription.completed", "transcript": " 你好 "},
            {"type": "response.audio_transcript.done", "transcript": "assistant should be ignored"},
        ])
        res = asr_omni.transcribe_file(self.audio, key_file=self.key, timeout_s=1.0)
        self.assertTrue(res["ok"])
        self.assertEqual(res["text"], "你好")
        self.assertEqual(res["input_audio_s"], 0.25)

    def test_asr_rejects_too_long_audio(self):
        self._fake_pcm(duration=25.0)
        self._install_fake_conv([{"type": "conversation.item.input_audio_transcription.completed", "transcript": "x"}])
        with self.assertRaises(ValueError) as cm:
            asr_omni.transcribe_file(self.audio, key_file=self.key, timeout_s=1.0, max_audio_s=20.0)
        self.assertIn("too long", str(cm.exception))

    def test_asr_decode_timeout_raises_timeout(self):
        def fake_run(*args, **kwargs):
            raise subprocess.TimeoutExpired(cmd="ffmpeg", timeout=kwargs.get("timeout"))
        asr_omni.subprocess.run = fake_run
        target = self.tmp / "out.pcm"
        with self.assertRaises(TimeoutError) as cm:
            asr_omni._to_pcm16k(self.audio, target, timeout_s=0.1)
        self.assertIn("decode timeout", str(cm.exception))

    def test_asr_empty_key_or_file_rejected_without_network(self):
        empty_key = self.tmp / "empty_key"
        empty_key.write_text("", encoding="utf-8")
        with self.assertRaises(RuntimeError) as cm:
            asr_omni.transcribe_file(self.audio, key_file=empty_key)
        self.assertIn("empty DashScope key", str(cm.exception))
        with self.assertRaises(RuntimeError):
            asr_omni.transcribe_file(self.tmp / "missing.webm", key_file=self.key)


class QwenTtsTests(unittest.TestCase):
    def setUp(self):
        self.tmp = Path(tempfile.mkdtemp(prefix="v01-tts-"))
        self.key = self.tmp / "key"
        self.key.write_text("test-key-not-real", encoding="utf-8")
        import dashscope.audio.tts_v2 as tts_mod
        self.tts_mod = tts_mod
        self.old_synth = tts_mod.SpeechSynthesizer
        self.old_run = qwen_tts.subprocess.run
        self.old_slots = qwen_tts._TTS_SLOTS

    def tearDown(self):
        self.tts_mod.SpeechSynthesizer = self.old_synth
        qwen_tts.subprocess.run = self.old_run
        qwen_tts._TTS_SLOTS = self.old_slots

    def _install_fake_provider(self, on_call):
        self.init_args = []
        captured = self.init_args
        class FakeSynth:
            def __init__(self, model, voice, **kwargs):
                self.model = model
                self.voice = voice
                self.kwargs = kwargs
                captured.append(dict(model=model, voice=voice, **kwargs))
            def call(self, text, timeout_millis=None):
                return on_call(text, timeout_millis)
        self.tts_mod.SpeechSynthesizer = FakeSynth

    def _install_fake_ffmpeg(self, out_dir_holder):
        def fake_run(args, **kwargs):
            if args and args[0] == "ffmpeg":
                pcm_path = Path(args[-1])
                pcm_path.write_bytes(b"\x00\x00" * 24000)  # 0.5s 24k mono
                out_dir_holder.append(pcm_path)
                return subprocess.CompletedProcess(args, 0, b"", b"")
            if args and args[0] == "ffprobe":
                return subprocess.CompletedProcess(args, 0, "0.5\n", "")
            raise AssertionError(f"unexpected subprocess {args}")
        qwen_tts.subprocess.run = fake_run

    def test_tts_text_validation_before_provider(self):
        self._install_fake_provider(lambda text, timeout_millis: b"never")
        with self.assertRaises(ValueError):
            qwen_tts.synthesize_qwen("   ", self.tmp / "out", key_file=self.key)
        with self.assertRaises(ValueError):
            qwen_tts.synthesize_qwen("x" * 20, self.tmp / "out", key_file=self.key, max_text_chars=10)

    def test_tts_passes_timeout_millis_and_parses_duration(self):
        calls = []
        def on_call(text, timeout_millis):
            calls.append((text, timeout_millis))
            return b"fake-mp3-bytes"
        self._install_fake_provider(on_call)
        pcm_paths = []
        self._install_fake_ffmpeg(pcm_paths)
        res = qwen_tts.synthesize_qwen("你好", self.tmp / "out", key_file=self.key, timeout_s=2.5)
        self.assertEqual(len(calls), 1)
        self.assertEqual(calls[0][0], "你好")
        self.assertEqual(calls[0][1], 2500)
        self.assertTrue(Path(res["pcm_path"]).exists())
        self.assertEqual(res["pcm_bytes"], 48000)
        self.assertEqual(res["audio_duration_s"], 0.5)
        self.assertEqual(res["pcm_ms"], 1000)

    def test_instruction_only_reaches_synth_constructor_and_never_bleeds_to_next_request(self):
        texts = []
        self._install_fake_provider(lambda text, timeout: texts.append(text) or b"fake")
        self._install_fake_ffmpeg([])
        cue = qwen_tts.TONE_CUES["curious"][0]
        for instruction in (cue, None):
            qwen_tts.synthesize_qwen("你也来了？", self.tmp / "out", key_file=self.key, voice="test",
                                     speech_rate=1.15, instruction=instruction)
        plain = dict(model="qwen-audio-3.1-tts-flash", voice="test", speech_rate=1.15)
        self.assertEqual(self.init_args, [dict(plain, instruction=cue), plain])
        self.assertEqual(texts, ["你也来了？"] * 2)

    def test_tts_empty_audio_rejected(self):
        self._install_fake_provider(lambda text, timeout_millis: b"")
        with self.assertRaises(RuntimeError) as cm:
            qwen_tts.synthesize_qwen("你好", self.tmp / "out", key_file=self.key)
        self.assertIn("empty audio", str(cm.exception))

    def test_tts_timeout_bounds_wait_and_limits_lingering_slots(self):
        release = threading.Event()
        entered = threading.Event()
        def on_call(text, timeout_millis):
            entered.set()
            release.wait(2.0)
            return b"late-audio"
        self._install_fake_provider(on_call)
        pcm_paths = []
        self._install_fake_ffmpeg(pcm_paths)
        t0 = time.monotonic()
        with self.assertRaises(TimeoutError):
            qwen_tts.synthesize_qwen("你好", self.tmp / "out", key_file=self.key, timeout_s=0.05)
        self.assertLess(time.monotonic() - t0, 1.5, "outer await bounded")
        self.assertTrue(entered.wait(0.5))
        release.set()
        # 释放后槽位最终归还（done_callback）
        for _ in range(50):
            if qwen_tts._TTS_SLOTS.acquire(blocking=False):
                qwen_tts._TTS_SLOTS.release()
                break
            time.sleep(0.02)
        else:
            self.fail("TTS slot not released after thread finished")


if __name__ == "__main__":
    unittest.main(verbosity=2)


class VoiceManagerTests(unittest.TestCase):
    def setUp(self):
        self.tmp = Path(tempfile.mkdtemp(prefix="v01-voice-"))
        self.vfile = self.tmp / "voice_id.txt"
        self.key = self.tmp / "key"
        self.key.write_text("test-key-not-real", encoding="utf-8")

    def _manager(self, http_post, **kw):
        return voice_manager.VoiceManager(
            voice_file=self.vfile, cache_dir=self.tmp / "voices", key_file=self.key,
            volc_key_file=self.tmp / "volc_key",
            http_post=http_post, ffprobe=False, poll_attempts=2,
            poll_interval_s=0, sleep_fn=lambda _s: None, **kw,
        )

    def test_voice_set_info_validation_and_default(self):
        calls = []
        m = self._manager(lambda *a, **k: {"output": {}})
        info = m.info()
        self.assertEqual(info["voice_id"], "longanhuan_v3.1")
        self.assertTrue(info["ok"])
        res = m.set_current("qwen-audio-3.1-tts-flash-annon-abc", "小满")
        self.assertTrue(res["ok"])
        self.assertEqual(self.vfile.read_text(encoding="utf-8").strip(), "qwen-audio-3.1-tts-flash-annon-abc")
        info = m.info()
        self.assertEqual(info["voice_id"], "qwen-audio-3.1-tts-flash-annon-abc")
        self.assertEqual(info["name"], "小满")
        self.assertTrue(any(v["voice_id"] == info["voice_id"] for v in info["voices"]))
        with self.assertRaises(voice_manager.VoiceError):
            m.set_current("bad voice id\n")
        with self.assertRaises(voice_manager.VoiceError):
            m.set_current("")

    def test_voice_clone_mocked_payload_and_activate(self):
        calls = []
        def fake_post(url, payload, headers, timeout_s):
            calls.append((url, payload, headers, timeout_s))
            action = payload["input"]["action"]
            if action == "create_voice":
                return {"output": {"voice_id": "qwen-audio-3.1-tts-flash-new-123"}}
            if action == "query_voice":
                return {"output": {"status": "OK"}}
            raise AssertionError(action)
        m = self._manager(fake_post)
        res = m.clone_voice(b"RIFFfakewavdata", filename="ref.wav", name="新角色", prefix="newvoice", activate=True)
        self.assertTrue(res["ok"], res)
        self.assertTrue(res["activated"])
        self.assertEqual(res["status"], "OK")
        self.assertEqual(self.vfile.read_text(encoding="utf-8").strip(), "qwen-audio-3.1-tts-flash-new-123")
        create = calls[0]
        self.assertIn("/services/audio/tts/customization", create[0])
        inp = create[1]["input"]
        self.assertEqual(create[1]["model"], "voice-enrollment")
        self.assertEqual(inp["target_model"], "qwen-audio-3.1-tts-flash")
        self.assertEqual(inp["prefix"], "newvoice")
        self.assertEqual(inp["action"], "create_voice")
        self.assertTrue(inp["audio"].startswith("data:audio/wav;base64,"))
        self.assertEqual(create[2]["Authorization"], "Bearer test-key-not-real")
        info = m.info()
        entry = next(v for v in info["voices"] if v["voice_id"] == "qwen-audio-3.1-tts-flash-new-123")
        self.assertEqual(entry["name"], "新角色")
        self.assertTrue(Path(entry["reference_file"]).exists())
        meta_text = (self.tmp / "voices" / "voices.json").read_text(encoding="utf-8")
        self.assertNotIn("test-key-not-real", meta_text)

    def test_voice_clone_deploying_not_activated(self):
        def fake_post(url, payload, headers, timeout_s):
            if payload["input"]["action"] == "create_voice":
                return {"output": {"voice_id": "qwen-audio-3.1-tts-flash-dep-1"}}
            return {"output": {"status": "DEPLOYING"}}
        m = self._manager(fake_post)
        res = m.clone_voice(b"ID3fake", filename="ref.mp3", name="审核中", prefix="dep", activate=True)
        self.assertTrue(res["ok"], res)
        self.assertFalse(res["activated"])
        self.assertEqual(res["status"], "DEPLOYING")
        self.assertNotEqual(m.current_voice_id(), "qwen-audio-3.1-tts-flash-dep-1")
        with self.assertRaises(voice_manager.VoiceError):
            m.clone_voice(b"RIFF", filename="ref.txt")
        with self.assertRaises(voice_manager.VoiceError):
            m.clone_voice(b"", filename="ref.wav")


class VoiceManagerVolcTests(unittest.TestCase):
    def setUp(self):
        self.tmp = Path(tempfile.mkdtemp(prefix="v01-voice-volc-"))
        self.vfile = self.tmp / "voice_id.txt"
        self.key = self.tmp / "qwen_key"
        self.key.write_text("test-key-not-real", encoding="utf-8")
        self.volc_key = self.tmp / "volc_key"
        self.volc_key.write_text("volc-secret-not-real", encoding="utf-8")

    def _manager(self, http_post):
        return voice_manager.VoiceManager(
            voice_file=self.vfile, cache_dir=self.tmp / "voices", key_file=self.key,
            volc_key_file=self.volc_key, http_post=http_post, ffprobe=False,
            poll_attempts=2, poll_interval_s=0, sleep_fn=lambda _s: None,
        )

    def test_volc_set_key_and_provider_switch_never_leaks_key(self):
        m = self._manager(lambda *a, **k: {"output": {}})
        self.assertTrue(m.info()["volc_key_configured"])
        self.assertNotIn("volc-secret-not-real", json.dumps(m.info(), ensure_ascii=False))
        res = m.set_current("S_volcvoice_123", "豆包音色", provider="volcengine")
        self.assertTrue(res["ok"])
        self.assertEqual(res["provider"], "volcengine")
        self.assertEqual(m.active_provider(), "volcengine")
        self.assertEqual(m.current_voice_id(), "S_volcvoice_123")
        self.assertEqual(res["voice_id"], "S_volcvoice_123")
        # 写新 key 后 info 也不回显明文
        m.set_volc_key("another-secret-key")
        self.assertNotIn("another-secret-key", json.dumps(m.info(), ensure_ascii=False))

    def test_volc_register_and_query_mocked_payload(self):
        calls = []
        def fake_post(url, payload, headers, timeout_s):
            calls.append((url, payload, headers, timeout_s))
            if url.endswith("/voice_clone"):
                return {"code": 0, "speaker_id": "S_custom_12345", "status": 2, "speaker_status": [{"model_type": 5, "demo_audio": "https://demo/1"}]}
            if url.endswith("/get_voice"):
                return {"code": 0, "speaker_id": "S_custom_12345", "status": 2, "speaker_status": [{"model_type": 5, "demo_audio": "https://demo/1"}]}
            raise AssertionError(url)
        m = self._manager(fake_post)
        res = m.volc_register_voice(
            b"RIFFfakewav", filename="ref.wav", custom_speaker_id="AnnonVoice_01",
            name="豆包角色", prompt_text="大家好", activate=True,
        )
        self.assertTrue(res["ok"], res)
        self.assertTrue(res["ready"])
        self.assertTrue(res["activated"])
        self.assertEqual(res["speaker_id"], "S_custom_12345")
        self.assertEqual(m.active_provider(), "volcengine")
        self.assertEqual(m.current_voice_id(), "S_custom_12345")
        url, payload, headers, _ = calls[0]
        self.assertTrue(url.endswith("/api/v3/tts/voice_clone"))
        self.assertEqual(headers.get("X-Api-Key"), "volc-secret-not-real")
        self.assertTrue(headers.get("X-Api-Request-Id"))
        self.assertEqual(payload["speaker_id"], "custom_speaker_id")
        self.assertEqual(payload["custom_speaker_id"], "AnnonVoice_01")
        self.assertEqual(payload["audio"]["format"], "wav")
        self.assertEqual(base64.b64decode(payload["audio"]["data"]), b"RIFFfakewav")
        self.assertEqual(payload["language"], 0)
        self.assertEqual(payload["extra_params"]["prompt_text"], "大家好")
        q = m.volc_query_voice("S_custom_12345")
        self.assertTrue(q["ok"])
        self.assertTrue(q["ready"])
        # 超过 10MB 被拒绝
        with self.assertRaises(voice_manager.VoiceError):
            m.volc_register_voice(b"x" * (10 * 1024 * 1024 + 1), filename="ref.wav", speaker_id="S_12345678")
        with self.assertRaises(voice_manager.VoiceError):
            m.volc_register_voice(b"RIFF", filename="ref.txt", speaker_id="S_12345678")


class VolcTtsTests(unittest.TestCase):
    def setUp(self):
        self.tmp = Path(tempfile.mkdtemp(prefix="v01-volc-tts-"))
        self.key = self.tmp / "volc_key"
        self.key.write_text("volc-test-key-not-real", encoding="utf-8")
        self.old_urlopen = volc_tts._urlopen
        self.calls = []

    def tearDown(self):
        volc_tts._urlopen = self.old_urlopen

    def _install_fake(self, chunks):
        class FakeResp:
            headers = {"Content-Type": "text/plain; charset=utf-8"}
            def __init__(self, pieces):
                self.pieces = list(pieces)
                self.closed = False
            def read(self, n=4096):
                return self.pieces.pop(0) if self.pieces else b""
            def close(self):
                self.closed = True
        def fake_open(req, timeout):
            self.calls.append((req, timeout))
            return FakeResp(chunks)
        volc_tts._urlopen = fake_open

    def test_volc_tts_jsonl_stream_payload_pcm_and_headers(self):
        raw1 = b"\x01\x02" * 240  # 0.01s @ 24k mono s16le
        raw2 = b"\x05\x06" * 240
        audio1 = base64.b64encode(raw1).decode()
        audio2 = base64.b64encode(raw2).decode()
        lines = (
            json.dumps({"event": "ready", "session_id": "sess-1"}) + "\n" +
            json.dumps({"event": "audio", "audio": audio1[:4]})[:-1] +  # 故意断行/半行
            "\n" + json.dumps({"event": "audio", "audio": audio2}) + "\n" +
            json.dumps({"event": "final", "is_final": True, "reason": "TTS_STREAM_FINAL_REASON_CLOSED"}) + "\n"
        ).encode()
        # 切成小块模拟 HTTP chunk 与半行
        chunks = [lines[:17], lines[17:53], lines[53:]]
        # 上面的 ready 行被截断成非合法 JSON 会失败；改为正确事件流并跨块拆行
        event1 = (json.dumps({"event": "ready", "session_id": "sess-1"}) + "\n").encode()
        event2 = (json.dumps({"event": "audio", "audio": audio1}) + "\n").encode()
        event3 = (json.dumps({"event": "audio", "audio": audio2}) + "\n").encode()
        event4 = (json.dumps({"event": "final", "is_final": True, "reason": "TTS_STREAM_FINAL_REASON_CLOSED"}) + "\n").encode()
        allb = event1 + event2 + event3 + event4
        cut = len(event1) + 8  # 在第二行中间切
        self._install_fake([allb[:cut], allb[cut:len(event1)+len(event2)+5], allb[len(event1)+len(event2)+5:]])
        res = volc_tts.synthesize_volc("你好呀", self.tmp / "out", voice_id="zh_female_test", key_file=self.key, speed=1.15, timeout_s=3)
        self.assertEqual(res["provider"], "volcengine")
        self.assertEqual(res["pcm_bytes"], 960)
        self.assertEqual(res["audio_duration_s"], 0.02)
        self.assertTrue(Path(res["pcm_path"]).exists())
        self.assertEqual(Path(res["pcm_path"]).read_bytes(), raw1 + raw2)
        self.assertEqual(res["final"], True)
        self.assertEqual(res["session_id"], "sess-1")
        req, timeout = self.calls[0]
        self.assertIn("/api/v3/text-to-speech/zh_female_test/streaming", req.full_url)
        headers = {k.lower(): v for k, v in req.header_items()}
        self.assertEqual(headers.get("x-api-key"), "volc-test-key-not-real")
        self.assertTrue(headers.get("x-request-id"))
        body = json.loads(req.data.decode("utf-8"))
        self.assertEqual(body["text"], "你好呀")
        self.assertEqual(body["model_id"], "doubao-seed-tts-3.0")
        self.assertEqual(body["output_format"], {"format": "pcm", "sample_rate": 24000})
        self.assertEqual(body["voice_settings"]["speed"], 1.15)
        self.assertEqual(body["voice_settings"]["fidelity_boost"], False)
        self.assertEqual(body["language_code"], "zh-CN")
        self.assertEqual(timeout, 3)

    def test_volc_tts_error_event_and_validation(self):
        self._install_fake([json.dumps({"event": "error", "error": {"code": "bad", "message": "nope", "request_id": "r1"}}).encode() + b"\n"])
        with self.assertRaises(RuntimeError) as cm:
            volc_tts.synthesize_volc("你好", self.tmp / "out", voice_id="v1", key_file=self.key)
        self.assertIn("Volcengine TTS error: bad", str(cm.exception))
        with self.assertRaises(ValueError):
            volc_tts.synthesize_volc("  ", self.tmp / "out", voice_id="v1", key_file=self.key)
        with self.assertRaises(ValueError):
            volc_tts.synthesize_volc("你好", self.tmp / "out", voice_id="", key_file=self.key)
        # 空 key 文件应由 _read_key 拒绝，不发起请求
        empty = self.tmp / "empty_key"
        empty.write_text("", encoding="utf-8")
        old_env = os.environ.pop("VOLC_TTS_API_KEY", None)
        try:
            with self.assertRaises(RuntimeError):
                volc_tts.synthesize_volc("你好", self.tmp / "out", voice_id="v1", key_file=empty)
        finally:
            if old_env is not None:
                os.environ["VOLC_TTS_API_KEY"] = old_env
