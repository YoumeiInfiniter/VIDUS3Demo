#!/usr/bin/env python3
"""豆包语音合成 3.0 单向流式 HTTP 适配器（火山引擎）。

接口：POST https://voice.cn-beijing.volces.com/api/v3/text-to-speech/{voice_id}/streaming
- 一次提交完整文本，服务端以 JSONL 流返回 ready/audio/final 事件；
- 仅支持豆包语音合成大模型 3.0 音色；
- 输出 PCM 24kHz mono s16le（与 Vidu 当前音频格式对齐，无需 ffmpeg）；
- API Key 只从环境变量或本机缓存文件读取，不写入仓库/日志。
"""
from __future__ import annotations

import base64
import json
import os
import time
import urllib.error
import urllib.parse
import urllib.request
import uuid
from pathlib import Path

BASE_URL = "https://voice.cn-beijing.volces.com/api/v3/text-to-speech"
DEFAULT_MODEL = "doubao-seed-tts-3.0"
DEFAULT_KEY_FILE = Path.home() / ".vidus3demo" / "TTS" / "volc_tts_api_key"
DEFAULT_SAMPLE_RATE = 24000
MAX_TEXT_CHARS = 10000


def _read_key(key_file: Path | str | None = None) -> str:
    env = os.environ.get("VOLC_TTS_API_KEY", "").strip()
    if env:
        return env
    path = Path(key_file) if key_file else DEFAULT_KEY_FILE
    try:
        key = path.read_text(encoding="utf-8").strip()
    except OSError:
        key = ""
    if not key:
        raise RuntimeError("empty Volcengine TTS API key (set VOLC_TTS_API_KEY or put it in volc_tts_api_key)")
    return key


def _urlopen(req, timeout):
    return urllib.request.urlopen(req, timeout=timeout)


def _handle_event(line: bytes, audio_parts: list[bytes], state: dict) -> None:
    text = line.decode("utf-8", "replace").strip()
    if not text:
        return
    try:
        obj = json.loads(text)
    except Exception as e:
        raise RuntimeError(f"Volcengine TTS JSONL parse error: {type(e).__name__}: {e}") from e
    ev = obj.get("event")
    if ev == "ready":
        state["session_id"] = obj.get("session_id") or state.get("session_id")
    elif ev == "audio":
        b64 = obj.get("audio") or ""
        if b64:
            chunk = base64.b64decode(b64)
            if chunk:
                if state.get("first_audio_s") is None:
                    state["first_audio_s"] = time.monotonic() - state["t_start"]
                audio_parts.append(chunk)
    elif ev == "error":
        err = obj.get("error") or {}
        raise RuntimeError(f"Volcengine TTS error: {err.get('code')}: {err.get('message')} (request_id={err.get('request_id') or obj.get('request_id') or ''})")
    elif ev == "final":
        state["final"] = True
        state["final_reason"] = obj.get("reason")


def synthesize_volc(
    text: str,
    out_dir: Path | str,
    *,
    voice_id: str,
    key_file: Path | str | None = None,
    model_id: str = DEFAULT_MODEL,
    language_code: str = "zh-CN",
    speed: float = 1.15,
    fidelity_boost: bool = False,
    timeout_s: float = 45.0,
    sample_rate: int = DEFAULT_SAMPLE_RATE,
    instructions: list[str] | None = None,
    similarity_boost: bool | None = None,
    session_id: str | None = None,
    save_audio: bool = True,
) -> dict:
    raw = str(text or "").strip()
    if not raw:
        raise ValueError("empty text")
    if len(raw) > MAX_TEXT_CHARS:
        raise ValueError(f"text too long ({len(raw)} > {MAX_TEXT_CHARS})")
    vid = str(voice_id or "").strip()
    if not vid:
        raise ValueError("empty voice_id")
    key = _read_key(key_file)
    out_dir = Path(out_dir)
    out_dir.mkdir(parents=True, exist_ok=True)
    stamp = f"{time.strftime('%H%M%S')}-{uuid.uuid4().hex[:6]}"
    pcm_path = out_dir / f"volc-{stamp}.pcm"
    speed = max(0.5, min(2.0, float(speed)))
    body = {
        "text": raw,
        "model_id": model_id or DEFAULT_MODEL,
        "language_code": language_code or "zh-CN",
        "output_format": {"format": "pcm", "sample_rate": int(sample_rate)},
        "voice_settings": {
            "speed": speed,
            "fidelity_boost": bool(fidelity_boost),
        },
        "enable_subtitle": False,
        "enable_inline_tag": False,
        "text_normalization": True,
    }
    if instructions:
        body["voice_settings"]["instructions"] = [str(x)[:80] for x in instructions if str(x).strip()][:8]
    if similarity_boost is not None:
        body["voice_settings"]["similarity_boost"] = bool(similarity_boost)
    if session_id:
        body["session_id"] = str(session_id)[:128]
    url = f"{BASE_URL}/{urllib.parse.quote(vid, safe='')}/streaming"
    req = urllib.request.Request(
        url,
        data=json.dumps(body, ensure_ascii=False).encode("utf-8"),
        headers={
            "Content-Type": "application/json",
            "X-Api-Key": key,
            "X-Request-Id": str(uuid.uuid4()),
        },
        method="POST",
    )
    t0 = time.monotonic()
    state = {"t_start": t0, "first_audio_s": None, "session_id": None, "final": False, "final_reason": ""}
    audio_parts: list[bytes] = []
    try:
        resp = _urlopen(req, timeout=timeout_s)
    except urllib.error.HTTPError as e:
        detail = ""
        try:
            detail = e.read().decode("utf-8", "replace")[:600]
        except Exception:
            pass
        raise RuntimeError(f"Volcengine TTS HTTP {e.code}: {detail or e.reason}") from e
    except Exception as e:
        raise RuntimeError(f"Volcengine TTS request failed: {type(e).__name__}: {e}") from e

    try:
        content_type = ""
        try:
            content_type = resp.headers.get("Content-Type", "") or ""
        except Exception:
            pass
        buf = b""
        while True:
            try:
                chunk = resp.read(4096)
            except Exception as e:
                raise RuntimeError(f"Volcengine TTS read failed: {type(e).__name__}: {e}") from e
            if not chunk:
                break
            buf += chunk
            while b"\n" in buf:
                line, buf = buf.split(b"\n", 1)
                if line.strip():
                    _handle_event(line, audio_parts, state)
            if time.monotonic() - t0 > timeout_s:
                raise TimeoutError(f"Volcengine TTS total timeout {timeout_s}s")
        if buf.strip():
            # 兼容最后一行没有换行符的响应
            try:
                _handle_event(buf, audio_parts, state)
            except RuntimeError:
                # 非 JSONL 的裸错误正文
                if not audio_parts:
                    raise RuntimeError(f"Volcengine TTS unexpected response: {buf[:300]!r} (content-type={content_type})")
                raise
    finally:
        try:
            resp.close()
        except Exception:
            pass

    pcm = b"".join(audio_parts)
    if not pcm:
        raise RuntimeError("Volcengine TTS returned empty audio")
    if save_audio:
        pcm_path.write_bytes(pcm)
        try:
            os.chmod(pcm_path, 0o600)
        except OSError:
            pass
    tts_s = time.monotonic() - t0
    duration = len(pcm) / 2.0 / float(sample_rate)
    return {
        "engine": "volcengine-tts-3.0",
        "provider": "volcengine",
        "model": model_id or DEFAULT_MODEL,
        "voice": vid,
        "text": raw,
        "pcm_path": str(pcm_path),
        "pcm_bytes": len(pcm),
        "pcm_format": f"s16le, {int(sample_rate)} Hz, mono",
        "pcm_ms": round(len(pcm) / 2.0 / (float(sample_rate) / 1000.0)),
        "audio_duration_s": round(duration, 3),
        "tts_s": round(tts_s, 3),
        "first_audio_s": round(state["first_audio_s"], 3) if state.get("first_audio_s") is not None else None,
        "ffmpeg_s": 0.0,
        "total_s": round(tts_s, 3),
        "session_id": state.get("session_id"),
        "final": bool(state.get("final")),
        "final_reason": state.get("final_reason") or "",
        "speech_rate": speed,
        "fidelity_boost": bool(fidelity_boost),
    }
