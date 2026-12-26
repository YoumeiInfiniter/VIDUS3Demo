#!/usr/bin/env python3
"""阿里云百炼 qwen3.8-omni-flash-realtime 转写适配器。

只取用户语音的转写文本（conversation.item.input_audio_transcription.completed），
不把模型生成的文本/音频当作主播回复；主播回复仍由自建 Harness 调 DeepSeek 生成。
浏览器负责采集麦克风音频；后端只接收音频文件/字节，不需要 pyaudio。
"""
from __future__ import annotations

import base64
import shutil
import subprocess
import tempfile
import threading
import time
from pathlib import Path

import dashscope
from dashscope.audio.qwen_omni import MultiModality, OmniRealtimeCallback, OmniRealtimeConversation

DEFAULT_KEY = Path.home() / ".vidus3demo" / "TTS" / "qwen_tts_api_key"
DEFAULT_MODEL = "qwen3.8-omni-flash-realtime"
DEFAULT_URL = "wss://cn-beijing.maas.qianwenaiapi.com/api-ws/v1/realtime"
ASR_INSTRUCTIONS = "你是语音转写器，只准确转写用户说的话，不要回答或生成任何回复。"


class _TranscriptCallback(OmniRealtimeCallback):
    def __init__(self):
        self.transcript = ""
        self.error = None
        self.events: list[str] = []
        self.done = threading.Event()
        self.started_at = 0.0
        self.completed = False
        self.closed = False
        self.close_info = ""

    def on_open(self):
        return

    def on_close(self, close_status_code, close_msg):
        self.closed = True
        self.close_info = f"close_code={close_status_code}, close_msg={close_msg}"
        self.done.set()

    def on_event(self, response):
        event_type = response.get("type")
        self.events.append(str(event_type))
        if event_type == "error":
            self.error = str(response)[:800]
            self.done.set()
        elif event_type == "conversation.item.input_audio_transcription.completed":
            self.transcript = str(response.get("transcript") or "").strip()
            self.completed = True
            self.done.set()


def _to_pcm16k(source: Path, target: Path, *, timeout_s: float = 10.0) -> float:
    try:
        proc = subprocess.run(
            ["ffmpeg", "-y", "-loglevel", "error", "-i", str(source), "-ar", "16000", "-ac", "1", "-f", "s16le", str(target)],
            capture_output=True,
            text=True,
            timeout=timeout_s,
        )
    except subprocess.TimeoutExpired as e:
        raise TimeoutError(f"ffmpeg decode timeout after {timeout_s}s") from e
    if proc.returncode != 0:
        raise RuntimeError(f"ffmpeg decode failed: {proc.stderr.strip()[:500]}")
    return target.stat().st_size / 2 / 16000.0


def transcribe_file(
    audio_path: Path,
    *,
    key_file: Path = DEFAULT_KEY,
    model: str = DEFAULT_MODEL,
    url: str = DEFAULT_URL,
    timeout_s: float = 20.0,
    max_audio_s: float = 20.0,
    decode_timeout_s: float = 10.0,
) -> dict:
    """把浏览器上传的音频文件转为 16k 单声道 PCM，调用 Omni Realtime 只取转写文本。"""
    start = time.monotonic()
    audio_path = Path(audio_path)
    key = Path(key_file).read_text(encoding="utf-8").strip().strip('"').strip("'")
    if not key:
        raise RuntimeError("empty DashScope key")
    if not audio_path.exists() or audio_path.stat().st_size == 0:
        raise RuntimeError("empty audio file")
    tmpdir = Path(tempfile.mkdtemp(prefix="v3asr-"))
    pcm_path = tmpdir / "input.pcm"
    try:
        duration_s = _to_pcm16k(audio_path, pcm_path, timeout_s=decode_timeout_s)
        if duration_s <= 0:
            raise RuntimeError("empty decoded audio")
        if duration_s > max_audio_s:
            raise ValueError(f"ASR audio too long ({duration_s:.1f}s > {max_audio_s:.1f}s)")
        pcm = pcm_path.read_bytes()
        cb = _TranscriptCallback()
        conv = OmniRealtimeConversation(model=model, callback=cb, url=url, api_key=key)
        conv.connect()
        try:
            conv.update_session(
                output_modalities=[MultiModality.TEXT],
                voice="Tina",
                instructions=ASR_INSTRUCTIONS,
                enable_input_audio_transcription=True,
                enable_turn_detection=False,
            )
            cb.started_at = time.monotonic()
            # 16k 单声道 16bit：3200 字节 = 100ms；按示例节流发送后手动 commit
            for offset in range(0, len(pcm), 3200):
                conv.append_audio(base64.b64encode(pcm[offset : offset + 3200]).decode("ascii"))
                time.sleep(0.01)
            conv.commit()
            done = cb.done.wait(timeout_s)
            if not done:
                raise TimeoutError(f"ASR timeout after {timeout_s}s")
            if cb.error:
                raise RuntimeError(f"ASR error: {cb.error}")
            if not cb.completed:
                raise RuntimeError(f"ASR returned no transcription (connection closed before completed event; {cb.close_info or 'no close info'})")
            if not cb.transcript:
                raise RuntimeError("ASR returned empty transcript")
            elapsed = time.monotonic() - start
            return {
                "ok": True,
                "engine": "dashscope qwen_omni",
                "model": model,
                "url": url,
                "text": cb.transcript,
                "input_audio_s": round(duration_s, 3),
                "pcm_bytes": len(pcm),
                "total_s": round(elapsed, 3),
                "asr_only": True,
                "events": sorted(set(cb.events)),
            }
        finally:
            try:
                conv.close()
            except Exception:
                pass
    finally:
        shutil.rmtree(tmpdir, ignore_errors=True)
