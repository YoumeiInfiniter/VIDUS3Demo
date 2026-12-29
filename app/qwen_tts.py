#!/usr/bin/env python3
"""Qwen-Audio-3.1-TTS-Flash 适配器（DashScope），输出 24kHz 单声道 s16le PCM 供 Vidu 使用。

密钥从仓库外 ~/.vidus3demo/TTS/qwen_tts_api_key 读取。
需在含 dashscope 的 Python 环境运行（当前 M venv 已安装）。
"""
from __future__ import annotations

import argparse
import concurrent.futures
import json
import os
import re
import subprocess
import threading
import time
import uuid
from pathlib import Path

DEFAULT_KEY = Path.home() / ".vidus3demo" / "TTS" / "qwen_tts_api_key"
BASE_WS = "wss://cn-beijing.maas.qianwenaiapi.com/api-ws/v1/inference"
DEFAULT_SPEECH_RATE = float(os.environ.get("QWEN_TTS_SPEECH_RATE", "1.15") or 1.15)
# 供应商请求超时后底层线程可能尚未退出；限制遗留并发，避免重复超时堆积线程。
_TTS_SLOTS = threading.BoundedSemaphore(2)


# Live replies use an internal enum. Never pass audience or model prose as instruction.
TONE_CUES = {
    "curious": ("带一点好奇，像在追问朋友刚提起的细节，句尾轻轻上扬。", "[curious]"),
    "empathetic": ("用温和、耐心的语气回应，语调平稳，句间自然停顿，不带笑。", "[empathetic]"),
    "playful": ("像和熟人开个小玩笑，略带笑意，语气轻松，不要笑出声。", "[mischievously]"),
    "surprised": ("像刚发现意外的细节，开头略微扬起，随后自然收住，不要喊。", "[amazed]"),
    "serious": ("语气认真克制，清楚地说出重点，句末自然收住。", "[serious]"),
}
# Strip inline voice markup before action checks, subtitles and memory. Ordinary
# brackets such as [VIP], [1] and explanatory parentheses are not voice cues.
_INLINE_CUE = re.compile(
    r"\[\s*(?:sad|amazed|deep and loud shouting|trembling|angry|excited|sarcastic|curious|"
    r"like dracula|bored|tired|scornful|shouting|asmr|panicked|mischievously|empathetic|"
    r"whispers|reluctantly|crying|serious|very slowly|very fast|gasp|sighing|clears throat|"
    r"giggles|laughing|cough|snorts|happy|surprised|playful|neutral|amused|thinking)\s*\]"
    r"|[（(]\s*(?:laughs?|chuckles?|sighs?|emm|breath|gasps?)\s*[)）]"
    r"|</?(?:speak|prosody|break|voice|emotion|instruction)\b[^>]*>", re.I,
)


def clean_spoken_text(text: str) -> str:
    # Re-check after removals so nested tags cannot reconstruct an active cue.
    while True:
        clean = _INLINE_CUE.sub("", text)
        if clean == text:
            return clean.strip()
        text = clean


def tone_input(text: str, plan: dict, *, first_segment: bool) -> tuple[str, str | None]:
    """Render the synthesis copy only. Each call starts a fresh Qwen request."""
    cue = TONE_CUES.get(plan["tone"])
    if cue and plan["mode"] == "instruction":
        return text, cue[0]
    if cue and plan["mode"] == "tag":
        tag = "[giggles]" if first_segment and plan["laugh"] else cue[1]
        return tag + text, None
    return text, None


def steady_chat_pcm(text: str, pcm: bytes) -> tuple[bytes, float]:
    """Lightly limit extreme Mandarin pace without shifting pitch or resynthesizing."""
    line = clean_spoken_text(text)
    count = len(re.findall(r"[一-鿿]", line))
    # Spelling, numbers, short interjections and silence-heavy lines are poor proxies.
    if count < 22 or count < len(line) * .72 or re.search(r"[a-zA-Z0-9…]", line) or not pcm:
        return pcm, 1.0
    cps = count * 48000 / len(pcm)
    if not 2.0 <= cps <= 7.0 or 3.45 <= cps <= 4.55:
        return pcm, 1.0
    factor = round(max(.90, min(1.08, (4.55 if cps > 4.55 else 3.45) / cps)), 3)
    if abs(factor - 1) < .015:
        return pcm, 1.0
    try:
        out = subprocess.run(
            ["ffmpeg", "-v", "error", "-f", "s16le", "-ar", "24000", "-ac", "1",
             "-i", "pipe:0", "-af", f"atempo={factor}", "-f", "s16le", "pipe:1"],
            input=pcm, capture_output=True, timeout=1, check=True).stdout
    except (OSError, subprocess.SubprocessError):
        return pcm, 1.0
    if len(out) % 2 or abs(len(out) * factor - len(pcm)) > len(pcm) * .02:
        return pcm, 1.0
    return out, factor


def synthesize_qwen(
    text: str,
    out_dir: Path,
    voice: str = "longanhuan_v3.1",
    model: str = "qwen-audio-3.1-tts-flash",
    key_file: Path = DEFAULT_KEY,
    save_mp3: bool = True,
    timeout_s: float = 30.0,
    max_text_chars: int = 2000,
    speech_rate: float | None = None,
    instruction: str | None = None,
) -> dict:
    import dashscope
    from dashscope.audio.tts_v2 import SpeechSynthesizer

    key = Path(key_file).read_text(encoding="utf-8").strip().strip('"').strip("'")
    if not key:
        raise RuntimeError("empty Qwen TTS key")
    text = str(text or "").strip()
    if not text:
        raise ValueError("empty TTS text")
    if len(text) > max_text_chars:
        raise ValueError(f"TTS text too long ({len(text)} chars > {max_text_chars})")
    dashscope.api_key = key
    dashscope.base_websocket_api_url = BASE_WS
    out_dir = Path(out_dir)
    out_dir.mkdir(parents=True, exist_ok=True)
    stamp = f"{time.strftime('%H%M%S')}-{uuid.uuid4().hex[:6]}"
    mp3_path = out_dir / f"qwen-{stamp}.mp3"
    pcm_path = out_dir / f"qwen-{stamp}.pcm"
    rate = float(speech_rate if speech_rate is not None else DEFAULT_SPEECH_RATE)
    rate = max(0.5, min(2.0, rate))
    start = time.monotonic()
    options = {"instruction": instruction} if instruction else {}
    synth = SpeechSynthesizer(model=model, voice=voice, speech_rate=rate, **options)
    if not _TTS_SLOTS.acquire(blocking=False):
        raise RuntimeError("Qwen TTS busy: too many unfinished supplier requests")
    pool = concurrent.futures.ThreadPoolExecutor(max_workers=1)
    released = False

    def _release(_fut=None):
        nonlocal released
        if not released:
            released = True
            try:
                _TTS_SLOTS.release()
            except ValueError:
                pass

    try:
        # SpeechSynthesizer.call 支持 timeout_millis；外层再留一点余量兜底。
        fut = pool.submit(synth.call, text, timeout_millis=int(timeout_s * 1000))
        fut.add_done_callback(_release)
        audio = fut.result(timeout=timeout_s + 1.0)
    except concurrent.futures.TimeoutError as e:
        # 不立即释放槽位：底层线程真正结束后由 done_callback 释放，限制遗留并发。
        raise TimeoutError(f"Qwen TTS timeout after {timeout_s}s") from e
    except Exception:
        _release()
        raise
    finally:
        pool.shutdown(wait=False)
    tts_done = time.monotonic()
    if not audio:
        raise RuntimeError("empty audio returned")
    if save_mp3:
        mp3_path.write_bytes(audio)
    try:
        proc = subprocess.run(
            ["ffmpeg", "-y", "-loglevel", "error", "-i", "pipe:0", "-ar", "24000", "-ac", "1", "-f", "s16le", str(pcm_path)],
            input=audio,
            capture_output=True,
            timeout=30,
        )
    except subprocess.TimeoutExpired as e:
        raise TimeoutError("ffmpeg PCM conversion timeout after 30s") from e
    ff_done = time.monotonic()
    if proc.returncode != 0:
        raise RuntimeError(f"ffmpeg failed: {proc.stderr.decode('utf-8', 'replace')}")
    pcm_bytes = pcm_path.stat().st_size
    probe = subprocess.run(
        ["ffprobe", "-v", "error", "-show_entries", "format=duration", "-of", "default=nk=1:nw=1", str(mp3_path if save_mp3 else pcm_path)],
        capture_output=True, text=True, timeout=5,
    )
    duration = float(probe.stdout.strip()) if probe.returncode == 0 and probe.stdout.strip() else None
    return {
        "engine": "DashScope SpeechSynthesizer",
        "model": model,
        "voice": voice,
        "speech_rate": rate,
        "base_websocket_api_url": BASE_WS,
        "text": text,
        "mp3_path": str(mp3_path) if save_mp3 else None,
        "pcm_path": str(pcm_path),
        "pcm_format": "s16le, 24000 Hz, mono",
        "pcm_bytes": pcm_bytes,
        "pcm_ms": round(pcm_bytes / 2 / 24.0),
        "tts_s": round(tts_done - start, 3),
        "ffmpeg_s": round(ff_done - tts_done, 3),
        "total_s": round(ff_done - start, 3),
        "audio_duration_s": duration,
    }


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--text", required=True)
    parser.add_argument("--out-dir", default="本地输出/tts")
    parser.add_argument("--voice", default="longanhuan_v3.1")
    parser.add_argument("--model", default="qwen-audio-3.1-tts-flash")
    parser.add_argument("--key-file", default=str(DEFAULT_KEY))
    args = parser.parse_args()
    result = synthesize_qwen(args.text, Path(args.out_dir), args.voice, args.model, Path(args.key_file))
    print(json.dumps(result, ensure_ascii=False, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
