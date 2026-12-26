#!/usr/bin/env python3
"""TTS 音色管理：查看/切换 voice_id、上传参考音频调用 DashScope 声音复刻。

说明（2026-12 阿里云百炼 Qwen-Audio 音色复刻）：
- 音色与 target_model 绑定，当前 TTS 模型为 qwen-audio-3.1-tts-flash；
- create_voice 走旧版通用网关（与项目现有小满音色创建方式一致），input.audio 支持 base64 data URI；
- 参考音频建议 10–30 秒清晰人声；本模块接受 3–60 秒、≤20MB 的 wav/mp3/m4a/ogg/flac；
- 创建后需查询状态，OK 才能用于合成；本模块最多轮询约 20 秒，未就绪返回 DEPLOYING 供稍后选择；
- 不记录 API Key；参考音频与元数据保存在缓存目录，不进入仓库。
"""
from __future__ import annotations

import base64
import json
import os
import re
import subprocess
import tempfile
import time
import urllib.error
import urllib.request
import uuid
from datetime import datetime
from pathlib import Path

from qwen_tts import DEFAULT_KEY

HERE = Path(__file__).resolve().parent
DEFAULT_VOICE_FILE = HERE / "私有素材" / "voice_id.txt"
DEFAULT_CACHE_DIR = Path.home() / ".vidus3demo" / "TTS" / "voices"
DEFAULT_VOLC_KEY_FILE = Path.home() / ".vidus3demo" / "TTS" / "volc_tts_api_key"
VOLC_CLONE_URL = "https://voice.cn-beijing.volces.com/api/v3/tts/voice_clone"
VOLC_GET_VOICE_URL = "https://voice.cn-beijing.volces.com/api/v3/tts/get_voice"
VOLC_AUDIO_FORMATS = {".wav", ".mp3", ".ogg", ".m4a", ".aac", ".pcm"}
VOLC_MAX_AUDIO_BYTES = 10 * 1024 * 1024
PROVIDERS = ("qwen", "volcengine")
DEFAULT_MODEL = "qwen-audio-3.1-tts-flash"
DEFAULT_VOICE_ID = "longanhuan_v3.1"
ENROLL_URL = "https://dashscope.aliyuncs.com/api/v1/services/audio/tts/customization"
MAX_AUDIO_BYTES = 20 * 1024 * 1024
VOICE_ID_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._:-]{0,199}$")
PREFIX_RE = re.compile(r"^[A-Za-z0-9]{1,10}$")
AUDIO_MIME = {
    ".wav": "audio/wav",
    ".mp3": "audio/mpeg",
    ".m4a": "audio/mp4",
    ".ogg": "audio/ogg",
    ".flac": "audio/flac",
}


def _now() -> str:
    return datetime.now().strftime("%Y-%m-%d %H:%M:%S")


class VoiceError(ValueError):
    pass


def http_post_json(url: str, payload: dict, headers: dict, timeout_s: float) -> dict:
    data = json.dumps(payload, ensure_ascii=False).encode("utf-8")
    req = urllib.request.Request(url, data=data, headers=headers, method="POST")
    try:
        with urllib.request.urlopen(req, timeout=timeout_s) as resp:
            raw = resp.read()
    except urllib.error.HTTPError as e:
        detail = ""
        try:
            detail = e.read().decode("utf-8", "replace")[:500]
        except Exception:
            pass
        raise VoiceError(f"语音服务 HTTP {e.code}: {detail or e.reason}") from e
    except Exception as e:
        raise VoiceError(f"语音服务请求失败: {type(e).__name__}: {e}") from e
    try:
        return json.loads(raw.decode("utf-8"))
    except Exception as e:
        raise VoiceError(f"语音服务返回非 JSON: {raw[:200]!r}") from e


class VoiceManager:
    def __init__(
        self,
        *,
        voice_file: Path | str | None = None,
        cache_dir: Path | str | None = None,
        key_file: Path | str | None = None,
        volc_key_file: Path | str | None = None,
        model: str = DEFAULT_MODEL,
        enroll_url: str = ENROLL_URL,
        volc_clone_url: str = VOLC_CLONE_URL,
        volc_get_voice_url: str = VOLC_GET_VOICE_URL,
        http_post=http_post_json,
        ffprobe: bool = True,
        poll_attempts: int = 8,
        poll_interval_s: float = 2.0,
        sleep_fn=time.sleep,
    ):
        self.voice_file = Path(voice_file) if voice_file else DEFAULT_VOICE_FILE
        self.cache_dir = Path(cache_dir) if cache_dir else DEFAULT_CACHE_DIR
        self.meta_file = self.cache_dir / "voices.json"
        self.provider_file = self.cache_dir / "active_provider.txt"
        self.ref_dir = self.cache_dir / "refs"
        self.key_file = Path(key_file) if key_file else DEFAULT_KEY
        self.volc_key_file = Path(volc_key_file) if volc_key_file else DEFAULT_VOLC_KEY_FILE
        self.model = model
        self.enroll_url = enroll_url
        self.volc_clone_url = volc_clone_url
        self.volc_get_voice_url = volc_get_voice_url
        self.http_post = http_post
        self.use_ffprobe = ffprobe
        self.poll_attempts = max(1, int(poll_attempts))
        self.poll_interval_s = max(0.0, float(poll_interval_s))
        self.sleep_fn = sleep_fn

    # ---------- metadata & current ----------
    def _load_meta(self) -> dict:
        try:
            data = json.loads(self.meta_file.read_text(encoding="utf-8"))
            if isinstance(data, dict):
                data.setdefault("voices", [])
                data.setdefault("current", {})
                return data
        except Exception:
            pass
        return {"voices": [], "current": {}}

    def _save_meta(self, meta: dict) -> None:
        self.meta_file.parent.mkdir(parents=True, exist_ok=True)
        tmp = self.meta_file.with_suffix(".json.tmp")
        tmp.write_text(json.dumps(meta, ensure_ascii=False, indent=2), encoding="utf-8")
        os.chmod(tmp, 0o600)
        tmp.replace(self.meta_file)

    def active_provider(self) -> str:
        try:
            p = self.provider_file.read_text(encoding="utf-8").strip().lower()
            if p in PROVIDERS:
                return p
        except OSError:
            pass
        try:
            cur = self._load_meta().get("current", {})
            p = str(cur.get("provider") or "").strip().lower()
            if p in PROVIDERS:
                return p
        except Exception:
            pass
        return "qwen"

    def current_voice_id(self) -> str:
        try:
            v = self.voice_file.read_text(encoding="utf-8").strip()
            if v:
                return v
        except OSError:
            pass
        return DEFAULT_VOICE_ID

    def _find_voice(self, meta: dict, voice_id: str) -> dict | None:
        for v in meta.get("voices", []):
            if isinstance(v, dict) and v.get("voice_id") == voice_id:
                return v
        return None

    def info(self) -> dict:
        meta = self._load_meta()
        provider = self.active_provider()
        current_id = self.current_voice_id()
        cur = self._find_voice(meta, current_id) or {}
        if meta.get("current", {}).get("voice_id") != current_id or meta.get("current", {}).get("provider") != provider:
            meta["current"] = {"voice_id": current_id, "name": cur.get("name") or meta.get("current", {}).get("name") or "", "model": cur.get("model") or (self.model if provider == "qwen" else "doubao-seed-tts-3.0"), "provider": provider, "updated_at": _now()}
            self._save_meta(meta)
        voices = []
        for v in meta.get("voices", []):
            if isinstance(v, dict):
                vv = dict(v)
                vv.setdefault("provider", "qwen")
                voices.append(vv)
        return {
            "ok": True,
            "provider": provider,
            "providers": ["qwen", "volcengine"],
            "voice_id": current_id,
            "name": cur.get("name") or meta.get("current", {}).get("name") or "当前音色",
            "model": (cur.get("model") if (cur.get("provider") or "qwen") == provider else None) or ("doubao-seed-tts-3.0" if provider == "volcengine" else self.model),
            "updated_at": meta.get("current", {}).get("updated_at") or cur.get("updated_at") or "",
            "source": cur.get("source") or ("default" if current_id == DEFAULT_VOICE_ID else "manual"),
            "default_voice_id": DEFAULT_VOICE_ID,
            "target_model": self.model,
            "volc_key_configured": self._volc_key_configured(),
            "voices": voices,
        }

    # ---------- set current voice ----------
    def set_current(self, voice_id: str, name: str | None = None, provider: str | None = None) -> dict:
        vid = str(voice_id or "").strip()
        if not VOICE_ID_RE.match(vid):
            raise VoiceError("voice_id 格式不合法（只允许字母/数字/._:-，1–200 字符）")
        prov = str(provider or self.active_provider() or "qwen").strip().lower()
        if prov not in PROVIDERS:
            raise VoiceError("provider 必须是 qwen 或 volcengine")
        meta = self._load_meta()
        now = _now()
        entry = self._find_voice(meta, vid)
        display = str(name or (entry or {}).get("name") or "").strip()[:80]
        model = self.model if prov == "qwen" else "doubao-seed-tts-3.0"
        if entry is None:
            entry = {
                "voice_id": vid, "name": display or vid, "provider": prov,
                "model": model, "source": "manual" if vid != DEFAULT_VOICE_ID else "default",
                "created_at": now, "updated_at": now, "status": "OK",
            }
            meta.setdefault("voices", []).append(entry)
        else:
            entry["provider"] = prov
            entry["model"] = model
            if display:
                entry["name"] = display
            entry["updated_at"] = now
        self.voice_file.parent.mkdir(parents=True, exist_ok=True)
        self.provider_file.parent.mkdir(parents=True, exist_ok=True)
        tmp = self.voice_file.with_suffix(".txt.tmp")
        tmp.write_text(vid + "\n", encoding="utf-8")
        try:
            os.chmod(tmp, 0o600)
        except OSError:
            pass
        tmp.replace(self.voice_file)
        self.provider_file.write_text(prov + "\n", encoding="utf-8")
        try:
            os.chmod(self.provider_file, 0o600)
        except OSError:
            pass
        meta["current"] = {"voice_id": vid, "name": entry.get("name") or "", "model": model, "provider": prov, "updated_at": now}
        self._save_meta(meta)
        return {"ok": True, "message": f"已切换音色（{prov}）；下一轮 TTS 生效，无需重启服务。", **self.info()}

    # ---------- audio validation ----------
    def _probe_duration(self, path: Path) -> float | None:
        if not self.use_ffprobe:
            return None
        try:
            p = subprocess.run(
                ["ffprobe", "-v", "error", "-show_entries", "format=duration",
                 "-of", "default=nw=1:nk=1", str(path)],
                capture_output=True, timeout=15,
            )
            if p.returncode != 0:
                return None
            return float((p.stdout or b"").decode("utf-8", "replace").strip())
        except Exception:
            return None

    def _api_key(self) -> str:
        key = os.environ.get("DASHSCOPE_API_KEY", "").strip()
        if key:
            return key
        try:
            key = self.key_file.read_text(encoding="utf-8").strip()
        except OSError:
            key = ""
        if not key:
            raise VoiceError("未找到 Qwen TTS API Key")
        return key

    def _enroll(self, payload: dict, api_key: str, timeout_s: float = 45.0) -> dict:
        headers = {"Authorization": f"Bearer {api_key}", "Content-Type": "application/json"}
        try:
            return self.http_post(self.enroll_url, payload, headers, timeout_s)
        except VoiceError:
            raise
        except Exception as e:  # noqa: BLE001
            raise VoiceError(f"声音复刻请求失败: {type(e).__name__}: {e}") from e

    def _query_status(self, voice_id: str, api_key: str) -> dict:
        payload = {"model": "voice-enrollment", "input": {"action": "query_voice", "voice_id": voice_id}}
        try:
            resp = self._enroll(payload, api_key, timeout_s=20.0)
            return resp.get("output") or {}
        except Exception:
            return {}

    def clone_voice(
        self,
        audio_bytes: bytes,
        *,
        filename: str = "reference.wav",
        content_type: str = "",
        name: str = "",
        prefix: str = "myvoice",
        activate: bool = True,
    ) -> dict:
        if not audio_bytes:
            raise VoiceError("参考音频为空")
        if len(audio_bytes) > MAX_AUDIO_BYTES:
            raise VoiceError("参考音频超过 20MB 限制")
        ext = Path(filename or "reference.wav").suffix.lower()
        if ext not in AUDIO_MIME:
            raise VoiceError("参考音频格式仅支持 wav / mp3 / m4a / ogg / flac")
        if not PREFIX_RE.match(prefix or ""):
            raise VoiceError("音色前缀只允许 1–10 位数字或英文字母")
        display = str(name or "").strip()[:80]
        if not display:
            display = f"复刻音色-{datetime.now().strftime('%m%d-%H%M')}"
        api_key = self._api_key()

        self.ref_dir.mkdir(parents=True, exist_ok=True)
        ref_path = self.ref_dir / f"ref-{datetime.now().strftime('%Y%m%d-%H%M%S')}-{uuid.uuid4().hex[:6]}{ext}"
        ref_path.write_bytes(audio_bytes)
        try:
            os.chmod(ref_path, 0o600)
        except OSError:
            pass
        try:
            p = subprocess.run(
                ["ffprobe", "-v", "error", "-show_entries", "format=duration", "-of", "default=nw=1:nk=1", str(ref_path)],
                capture_output=True, timeout=15,
            )
            dur = float((p.stdout or b"").decode("utf-8", "replace").strip()) if p.returncode == 0 else None
        except Exception:
            dur = None
        if dur is not None and (dur < 3.0 or dur > 60.0):
            # 仅在 ffprobe 可用且时长明显超出范围时拒绝；建议 10–30 秒
            try:
                ref_path.unlink(missing_ok=True)
            except OSError:
                pass
            raise VoiceError(f"参考音频时长 {dur:.1f}s，需在 3–60 秒之间（建议 10–30 秒清晰人声）")

        mime = AUDIO_MIME[ext]
        data_uri = f"data:{mime};base64," + base64.b64encode(audio_bytes).decode("ascii")
        inp = {
            "action": "create_voice",
            "target_model": self.model,
            "prefix": prefix,
            "audio": data_uri,
            "language_hints": ["zh"],
            "max_prompt_audio_length": 10.0 if dur is None else max(3.0, min(30.0, float(dur))),
            "enable_volume_normalization": "false",
        }
        resp = self._enroll({"model": "voice-enrollment", "input": inp}, api_key, timeout_s=90.0)
        voice_id = str((resp.get("output") or {}).get("voice_id") or "").strip()
        if not voice_id:
            msg = resp.get("message") or resp.get("code") or "未返回 voice_id"
            try:
                ref_path.unlink(missing_ok=True)
            except OSError:
                pass
            raise VoiceError(f"声音复刻失败: {msg}")

        status = "UNKNOWN"
        for i in range(self.poll_attempts):
            q = self._query_status(voice_id, api_key)
            status = str(q.get("status") or status or "UNKNOWN")
            if status in ("OK", "UNDEPLOYED"):
                break
            if i + 1 < self.poll_attempts:
                self.sleep_fn(self.poll_interval_s)

        now = _now()
        meta = self._load_meta()
        entry = {
            "voice_id": voice_id, "name": display, "model": self.model, "provider": "qwen",
            "source": "clone", "created_at": now, "updated_at": now,
            "status": status, "reference_file": str(ref_path),
            "duration_s": round(dur, 2) if dur is not None else None,
        }
        meta.setdefault("voices", []).append(entry)
        activated = False
        if activate and status == "OK":
            # 复用 set_current 的校验/写文件逻辑
            self._save_meta(meta)
            self.set_current(voice_id, display, provider="qwen")
            activated = True
            meta = self._load_meta()
        else:
            self._save_meta(meta)
        msg = "音色已创建并设为当前音色；下一轮 TTS 生效。" if activated else (
            f"音色已创建（voice_id={voice_id}，状态={status}）；状态为 OK 后可在音色列表设为当前音色。"
            if status != "OK" else f"音色已创建（voice_id={voice_id}）；可在列表中设为当前音色。"
        )
        return {"ok": True, "voice_id": voice_id, "status": status, "activated": activated, "name": display, "model": self.model, "message": msg, **self.info()}


    # ---------- Volcengine (Doubao TTS 3.0) ----------
    def _volc_key_configured(self) -> bool:
        if os.environ.get("VOLC_TTS_API_KEY", "").strip():
            return True
        try:
            return bool(self.volc_key_file.read_text(encoding="utf-8").strip())
        except OSError:
            return False

    def _volc_key(self) -> str:
        key = os.environ.get("VOLC_TTS_API_KEY", "").strip()
        if key:
            return key
        try:
            key = self.volc_key_file.read_text(encoding="utf-8").strip()
        except OSError:
            key = ""
        if not key:
            raise VoiceError("未配置豆包语音 API Key；请在后台音色页输入，或设置 VOLC_TTS_API_KEY")
        return key

    def set_volc_key(self, api_key: str) -> dict:
        key = str(api_key or "").strip()
        if not key or len(key) < 8 or len(key) > 300 or any(ch.isspace() for ch in key):
            raise VoiceError("豆包 API Key 格式不合法")
        self.volc_key_file.parent.mkdir(parents=True, exist_ok=True)
        tmp = self.volc_key_file.with_suffix(".txt.tmp")
        tmp.write_text(key + "\n", encoding="utf-8")
        try:
            os.chmod(tmp, 0o600)
        except OSError:
            pass
        tmp.replace(self.volc_key_file)
        return {"ok": True, "message": "豆包 API Key 已保存到本机缓存（不进仓库）；不会在页面回显。", **self.info()}

    def _volc_post(self, url: str, payload: dict, timeout_s: float = 60.0) -> dict:
        key = self._volc_key()
        headers = {
            "Content-Type": "application/json",
            "X-Api-Key": key,
            "X-Api-Request-Id": str(uuid.uuid4()),
        }
        try:
            resp = self.http_post(url, payload, headers, timeout_s)
        except VoiceError as e:
            msg = str(e)
            if "401" in msg or "45000010" in msg or "Invalid X-Api-Key" in msg:
                raise VoiceError(
                    "豆包语音鉴权失败（401 Invalid X-Api-Key）：请到豆包语音控制台「API 管理」重新复制当前项目的 API Key"
                    "（不是火山方舟 Ark Key，也不是 IAM AccessKey），确认项目与豆包语音服务已开通；保存后重试。原始信息：" + msg[:220]
                ) from e
            if "45000030" in msg or "requested resource not granted" in msg:
                raise VoiceError(
                    "豆包语音资源未开通（403 resource not granted）：请确认火山控制台左上角项目与当前 API Key 一致，"
                    "进入「开通管理」开通豆包声音复刻/音色注册相关模型服务（以及音色槽位/音色库权限），开通后稍等片刻再重试。原始信息：" + msg[:260]
                ) from e
            raise
        except Exception as e:  # noqa: BLE001
            raise VoiceError(f"豆包语音请求失败: {type(e).__name__}: {e}") from e
        if not isinstance(resp, dict):
            raise VoiceError("豆包语音返回格式异常")
        code = resp.get("code", 0)
        if code not in (0, None):
            raise VoiceError(f"豆包语音接口错误 code={code}: {resp.get('message') or ''}")
        return resp

    def volc_query_voice(self, speaker_id: str, custom_speaker_id: str = "") -> dict:
        sid = str(speaker_id or "").strip()
        custom = str(custom_speaker_id or "").strip()
        if not sid and not custom:
            raise VoiceError("缺少 speaker_id")
        payload = {"speaker_id": "custom_speaker_id" if custom else sid}
        if custom:
            payload["custom_speaker_id"] = custom
        resp = self._volc_post(self.volc_get_voice_url, payload, timeout_s=30.0)
        actual = str(resp.get("speaker_id") or (custom or sid))
        status = resp.get("status")
        speaker_status = resp.get("speaker_status") if isinstance(resp.get("speaker_status"), list) else []
        demo = ""
        for item in speaker_status:
            if isinstance(item, dict) and item.get("demo_audio"):
                demo = str(item.get("demo_audio"))
                if item.get("model_type") in (5, "5"):
                    break
        return {
            "ok": True, "provider": "volcengine", "speaker_id": actual,
            "status": status, "ready": status in (2, 4),
            "speaker_status": speaker_status, "demo_audio": demo,
            "available_training_times": resp.get("available_training_times"),
            "create_time": resp.get("create_time"),
        }

    def volc_register_voice(
        self,
        audio_bytes: bytes,
        *,
        filename: str = "reference.wav",
        speaker_id: str = "",
        custom_speaker_id: str = "",
        name: str = "",
        language: int = 0,
        prompt_text: str = "",
        demo_text: str = "",
        prosody_boost: bool = False,
        enable_audio_denoise: bool = False,
        disable_volume_normalization: bool = False,
        activate: bool = False,
    ) -> dict:
        if not audio_bytes:
            raise VoiceError("参考音频为空")
        if len(audio_bytes) > VOLC_MAX_AUDIO_BYTES:
            raise VoiceError("参考音频超过 10MB 限制（豆包要求 10–60 秒、≤10MB）")
        ext = Path(filename or "reference.wav").suffix.lower()
        if ext not in VOLC_AUDIO_FORMATS:
            raise VoiceError("豆包参考音频格式仅支持 wav / mp3 / ogg / m4a / aac / pcm")
        custom = str(custom_speaker_id or "").strip()
        sid = str(speaker_id or "").strip()
        if custom:
            if len(custom) < 8 or len(custom) > 255:
                raise VoiceError("custom_speaker_id 需为 8–255 位且符合豆包命名规则")
            req_speaker = "custom_speaker_id"
        elif sid:
            if not VOICE_ID_RE.match(sid):
                raise VoiceError("speaker_id 格式不合法")
            req_speaker = sid
        else:
            raise VoiceError("请填写已有 speaker_id，或填写 custom_speaker_id（仅后付费）")
        display = str(name or "").strip()[:80] or custom or sid
        self._volc_key()  # 提前校验密钥

        self.ref_dir.mkdir(parents=True, exist_ok=True)
        ref_path = self.ref_dir / f"volc-ref-{datetime.now().strftime('%Y%m%d-%H%M%S')}-{uuid.uuid4().hex[:6]}{ext}"
        ref_path.write_bytes(audio_bytes)
        try:
            os.chmod(ref_path, 0o600)
        except OSError:
            pass
        dur = self._probe_duration(ref_path)
        if dur is not None and (dur < 10.0 or dur > 60.0):
            try:
                ref_path.unlink(missing_ok=True)
            except OSError:
                pass
            raise VoiceError(f"豆包参考音频需为 10–60 秒，当前 {dur:.1f}s")
        payload = {
            "speaker_id": req_speaker,
            "audio": {"data": base64.b64encode(audio_bytes).decode("ascii"), "format": ext.lstrip(".")},
            "language": int(language),
        }
        if custom:
            payload["custom_speaker_id"] = custom
        extra = {}
        if prompt_text.strip():
            extra["prompt_text"] = prompt_text.strip()[:5000]
        if demo_text.strip():
            extra["demo_text"] = demo_text.strip()[:300]
        if prosody_boost:
            extra["prosody_boost"] = True
        if enable_audio_denoise:
            extra["enable_audio_denoise"] = True
        if disable_volume_normalization:
            extra["disable_volume_normalization"] = True
        if extra:
            payload["extra_params"] = extra
        resp = self._volc_post(self.volc_clone_url, payload, timeout_s=90.0)
        actual = str(resp.get("speaker_id") or custom or sid)
        status = resp.get("status")
        speaker_status = resp.get("speaker_status") if isinstance(resp.get("speaker_status"), list) else []
        demo = ""
        for item in speaker_status:
            if isinstance(item, dict) and item.get("demo_audio"):
                demo = str(item.get("demo_audio"))
                break
        # 训练可能异步：轮询 get_voice（若状态未 ready）
        for i in range(max(1, self.poll_attempts)):
            if status in (2, 4):
                break
            if i + 1 < self.poll_attempts:
                self.sleep_fn(self.poll_interval_s)
            try:
                q = self.volc_query_voice(actual, custom if custom else "")
                status = q.get("status", status)
                if q.get("demo_audio"):
                    demo = q["demo_audio"]
                speaker_status = q.get("speaker_status", speaker_status)
            except Exception:
                break
        now = _now()
        meta = self._load_meta()
        entry = {
            "voice_id": actual, "name": display, "provider": "volcengine",
            "model": "doubao-seed-tts-3.0", "source": "clone",
            "created_at": now, "updated_at": now, "status": "OK" if status in (2, 4) else str(status),
            "reference_file": str(ref_path), "duration_s": round(dur, 2) if dur is not None else None,
            "demo_audio": demo, "speaker_status": speaker_status,
        }
        meta.setdefault("voices", []).append(entry)
        self._save_meta(meta)
        ready = status in (2, 4)
        activated = False
        if activate and ready:
            self.set_current(actual, display, provider="volcengine")
            activated = True
        msg = (
            ("豆包音色已注册并设为当前音色；注意首次合成会激活音色并可能收取音色槽位费。" if activated
             else f"豆包音色已注册（speaker_id={actual}，状态={status}）；可在列表设为当前音色。提示：首次合成会激活音色并可能收取音色槽位费。")
            if ready else f"豆包音色已提交（speaker_id={actual}，状态={status}），训练可能仍在进行，请稍后查询状态。"
        )
        return {
            "ok": True, "provider": "volcengine", "speaker_id": actual, "voice_id": actual,
            "name": display, "status": status, "ready": ready, "activated": activated,
            "demo_audio": demo, "message": msg, **self.info(),
        }


VOICE_MANAGER = VoiceManager()
