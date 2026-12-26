#!/usr/bin/env python3
"""真人 MVP 实时链路：DeepSeek 台词 → 语音合成 → Vidu S3-Avatar 组件版（v0.1 安全修复）。

安全边界（A/B/C + P1）：
- 开场意图、request_id 在调用创建前持久化到仓库外；拿到 live_id 立即原子关联。
- 重启加载未结记录，只认同一 live_id 的有效查询 ended 才允许新开场；未知/缺凭证保持待核查。
- 短锁内先撤销发送/回合并转 stopping，网络查账和挂断放在锁外，并限制等待时间。
- 每场独占 session/WS/接收线程/看门狗/回合上下文；请求入队前固定 session_id/turn_id/request_id/generation。
- 停止幂等；旧 stop/beacon/interrupt/heartbeat 按 session/request 目标校验，不伤新场。
- 默认关闭真实 ASR/录制/曲库承诺；严格校验模型输出；仅完整发送后才写入已说历史。
- 凭证配置保存在项目外。场次档案和诊断日志按私有数据处理。
"""
from __future__ import annotations

import concurrent.futures
import json
import os
import queue
import shutil
import tempfile
import re
import threading
import time
import urllib.parse
import uuid
from collections import deque
from pathlib import Path

import websocket

from llm_client import LLMClient
from qwen_tts import synthesize_qwen, DEFAULT_KEY as TTS_KEY
from volc_tts import synthesize_volc
from voice_manager import VOICE_MANAGER
from gesture_library import (
    default_profile_id, normalize_profile, idle_motion_for, prompt_gesture_lines,
    resolve_gesture, avoid_reason, public_library, get_profile_label, thinking_motion_for,
)
from vidu_client import CACHE_ROOT, KEY_FILE as VIDU_KEY, create_session, get_live

HARNESS_DIR = Path(__file__).resolve().parent
REC_DIR = HARNESS_DIR / "记录" / "轮次1"
IMAGE_FILE = HARNESS_DIR / "私有素材" / "avatar.png"
VOICE_FILE = HARNESS_DIR / "私有素材" / "voice_id.txt"
DEEPSEEK_KEY = Path.home() / ".vidus3demo" / "deepseek_api_key"
LIVE_LOG = REC_DIR / "live_mvp.jsonl"
HARNESS_VERSION = "v0.1-demo-20261226"

IDLE_MOTION = {
    "enabled": True,
    "source": "mixed",
    "recommend": "intelligent",
    "motions": [
        {"name": "放松坐姿", "content": "保持自然坐姿，身体随着呼吸轻微起伏，视线温柔地看向镜头", "weight": 2.2, "description": "安静待机时最自然的状态"},
        {"name": "轻理头发", "content": "轻轻抬手把耳边的一缕头发拨到耳后，然后自然把手放下", "weight": 0.9, "description": "待机时偶尔整理仪表"},
        {"name": "扶耳机", "content": "轻轻扶一下耳机，随后把手放回腿上", "weight": 0.6, "description": "偶尔的小习惯动作"},
        {"name": "轻轻点头", "content": "看着镜头轻轻点一下头", "weight": 0.8, "description": "安静时自然回应"},
        {"name": "靠回椅背", "content": "稍微靠回椅背，放松肩膀", "weight": 0.7, "description": "待机时短暂放松"},
    ],
    "scheduling": {"motion_interval": 12, "rest_after_motion": 4},
}

ACTION_TEXT = {
    "wave": "自然地面向镜头挥挥手",
    "nod": "轻轻点头",
    "think": "若有所思地歪歪头",
    "shrug": "无奈地摊摊手",
    "idle": "自然看向镜头，表情放松",
    "none": "自然看向镜头",
}
ACTION_KEYS = tuple(ACTION_TEXT.keys())
EMOTION_KEYS = ("happy", "amused", "thinking", "surprised", "neutral")
RETRYABLE_STATUS = (0, 408, 409, 425, 429, 500, 502, 503, 504)
SONG_AVAILABLE = False  # 曲库未接入：禁止承诺已安排播放


def _env_float(name: str, default: float) -> float:
    try:
        v = float(os.environ.get(name, default))
        return v if v > 0 else default
    except (TypeError, ValueError):
        return default


# 0 = 不设自动时长上限（手动停止；心跳/首帧/暂停等安全保护仍在）；如需上限可显式传正数或设置环境变量
MAX_SESSION_SECONDS = _env_float("VIDU_MAX_SESSION_SECONDS", 90.0)
HEARTBEAT_TIMEOUT_SECONDS = _env_float("VIDU_HEARTBEAT_TIMEOUT_SECONDS", 60.0)
STOP_MARGIN_SECONDS = _env_float("VIDU_STOP_MARGIN_SECONDS", 2.0)
STOP_CONFIRM_SECONDS = _env_float("VIDU_STOP_CONFIRM_SECONDS", 8.0)
STOP_WAIT_SECONDS = _env_float("VIDU_STOP_WAIT_SECONDS", 10.0)
WATCHDOG_INTERVAL_SECONDS = _env_float("VIDU_WATCHDOG_INTERVAL", 0.25)
HANGUP_SETTLE_SECONDS = _env_float("VIDU_HANGUP_SETTLE_SECONDS", 1.0)
TURN_WAIT_SECONDS = _env_float("VIDU_TURN_WAIT_SECONDS", 90.0)
VERIFY_TIMEOUT_SECONDS = _env_float("VIDU_VERIFY_TIMEOUT_SECONDS", 8.0)
ACK_TIMEOUT_SECONDS = _env_float("VIDU_ACK_TIMEOUT_SECONDS", 15.0)
PCM_CHUNK_BYTES = int(os.environ.get("VIDU_PCM_CHUNK_BYTES", "4800") or 4800)
PCM_CHUNK_INTERVAL_SECONDS = float(os.environ.get("VIDU_PCM_CHUNK_INTERVAL", "0.1") or 0.1)
PCM_TAIL_CHUNKS = int(os.environ.get("VIDU_PCM_TAIL_CHUNKS", "8") or 8)
TTS_RETENTION_HOURS = float(os.environ.get("TTS_OUTPUT_RETENTION_HOURS", "24") or 24)

AVATAR_MAX_BYTES = int(os.environ.get("AVATAR_MAX_BYTES", str(10 * 1024 * 1024)))
AVATAR_MAGIC = [
    (b"\x89PNG\r\n\x1a\n", ".png", "image/png"),
    (b"\xff\xd8\xff", ".jpg", "image/jpeg"),
]


def _avatar_ext(data: bytes) -> tuple[str, str]:
    if data.startswith(b"\x89PNG\r\n\x1a\n"):
        return ".png", "image/png"
    if data.startswith(b"\xff\xd8\xff"):
        return ".jpg", "image/jpeg"
    if len(data) >= 12 and data[:4] == b"RIFF" and data[8:12] == b"WEBP":
        return ".webp", "image/webp"
    raise LiveError("仅支持 PNG / JPG / WebP 人物形象图片", "invalid_avatar", 400)



class LiveError(RuntimeError):
    """带 HTTP 语义的可捕获错误（替代旧 SystemExit）。"""

    def __init__(self, message: str, code: str = "error", http_status: int = 409, extra: dict | None = None):
        super().__init__(message)
        self.code = code
        self.http_status = int(http_status)
        self.extra = extra or {}


def _iso_now() -> str:
    return time.strftime("%Y-%m-%dT%H:%M:%S")


_SCRUB_KEYS = {"client_secret", "token", "secret", "authorization", "api_key", "password"}
_SCRUB_RE = re.compile(r"(内部权重|金额|amount)\s*[:：=]?\s*\d+(?:\.\d+)?")


def _scrub_text(text: str) -> str:
    return _SCRUB_RE.sub(lambda m: f"{m.group(1)}=[redacted]", str(text))


def _scrub_obj(obj):
    if isinstance(obj, dict):
        out = {}
        for k, v in obj.items():
            if str(k).lower() in _SCRUB_KEYS:
                out[k] = "[redacted]"
            else:
                out[k] = _scrub_obj(v)
        return out
    if isinstance(obj, list):
        return [_scrub_obj(x) for x in obj]
    if isinstance(obj, str):
        return _scrub_text(obj)
    return obj


def _atomic_write_json(path: Path, data: dict, mode: int = 0o600) -> None:
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(f".{path.name}.{os.getpid()}.{uuid.uuid4().hex[:6]}.tmp")
    try:
        tmp.write_text(json.dumps(data, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
        try:
            tmp.chmod(mode)
        except OSError:
            pass
        os.replace(tmp, path)
    finally:
        try:
            if tmp.exists():
                tmp.unlink()
        except OSError:
            pass


def _sanitize_config(config) -> dict:
    if not isinstance(config, dict):
        config = {}
    def s(key: str, limit: int = 4000) -> str:
        v = config.get(key, "")
        return str(v)[:limit] if isinstance(v, (str, int, float)) and not isinstance(v, bool) else (v[:limit] if isinstance(v, str) else "")
    out = {
        "personality": s("personality"), "style": s("style"), "redLines": s("redLines"),
        "paidRules": s("paidRules"), "themeTitle": s("themeTitle", 200), "mainline": s("mainline"),
        "queue": s("queue"), "opening": s("opening"), "transition": s("transition"), "farewell": s("farewell"),
        "song_available": False,
    }
    return out


_PUBLIC_TERM_REPLACEMENTS = (
    ("系统提示词", ""),
    ("提示词", ""),
    ("管理员", "我们这边"),
    ("后台", "我们这边"),
    ("幕后", "我们这边"),
    ("工作人员", "我们这边"),
    ("参考图", "道具"),
    ("系统配置", "设置"),
    ("API", ""),
)


def _sanitize_public_say(text: str) -> tuple[str, bool]:
    """避免后台/管理员/参考图等内部词从主播口中泄露给观众。"""
    out = str(text or "")
    changed = False
    for old, new in _PUBLIC_TERM_REPLACEMENTS:
        if old in out:
            out = out.replace(old, new)
            changed = True
    out = re.sub(r"我们这边(?:那边)?", "我们这边", out)
    return out, changed


def _sanitize_show_config(config) -> dict:
    """保存到场次档案的配置快照：只保留复盘需要的直播配置，不含任何密钥。"""
    if not isinstance(config, dict):
        return {}
    keys = (
        "version", "roleLocked", "personality", "style", "redLines", "paidRules",
        "themeTitle", "mainline", "queue", "opening", "transition", "farewell",
        "idleAutoTopic", "idleDelay", "idleTopics", "gestureProfile", "songAvailable",
    )
    out = {}
    for k in keys:
        v = config.get(k)
        if isinstance(v, (str, int, float, bool)) or v is None:
            out[k] = v[:4000] if isinstance(v, str) else v
    return out


def _build_system_prompt(config: dict, gesture_profile: str | None = None) -> str:
    c = _sanitize_config(config)
    pid = normalize_profile(gesture_profile)
    gesture_lines = prompt_gesture_lines(pid)
    return f"""你是这个直播节目的主持人。你的身份、节目名称和人设**以“人格设定”为准**：{c.get('personality', '')}
主题、开场或引导里沿用旧身份时，以当前人格设定为准。
说话风格：{c.get('style', '')}
当前节目主题：{c.get('themeTitle', '当前直播节目')}
当前主线/任务：{c.get('mainline', '')}
排队/节目状态：{c.get('queue', '')}
开场引导：{c.get('opening', '')}
主题过渡指令：{c.get('transition', '')}
下播/告别引导：{c.get('farewell', '')}

【直播红线】{c.get('redLines', '')}

【付费醒目留言规则】{c.get('paidRules', '')}
- 这一轮你只会收到一个焦点：可能是本地主人语音（最高优先级，优先于付费和普通弹幕）、付费醒目留言、普通弹幕或合并弹幕。
- 本地主人语音：先优先回应用户本人，可以自然对话；不要提及其他弹幕/假装看到全部。
- 付费留言：感谢送礼老板，但不要主动报平台金额、内部权重或打赏数额；观众自述的数字也不要复述为金额。能执行就执行，需要等的承诺何时兑现；做不到给替代或延后。
- 点歌/曲库能力当前关闭（song_available=false）：不要承诺“已安排播放/马上播/系统会播放/唱完就回”，不要编造整首歌词；可以自然接住请求、说明之后有条件再安排或给替代，然后接回主线；JSON 的 song 固定 false。
- 动作能力（分层）：Vidu 自己会生成头部微动/表情，不需要你控制；静默待机动作由 idle_motion 自动执行，不要写进本轮；正常说话时如果你想加一个轻微小动作，从下方【对话动作库】选择一个 gesture id（不必每轮都选，按语境、不要连续重复；系统会校验冷却并转成与语音同时开始的 type9）。观众明确要求**安全动作**（挥手、点头、站起来、靠近镜头、扶耳机等）时，把动作写进 motion，不能只在 say 里说；motion 默认与台词同时发生，用“一边说一边……”描述，**一轮只写一个简单动作，不要写“站起来又坐下”“多次重复同一动作”这类复合/重复动作**。**禁止动作**（抠手、说话时左右晃头、原地转圈/转身、脱鞋/穿鞋、蹲下/坐地上、走远/镜头跟随等）不要假装能做到：用角色内的自然口播说明现在做不到并给替代方案（如挥手、站起来展示、等道具准备好），不要填 motion/gesture。观众要求拿画面里已有的小道具（例如旁边的吉他）时，只要不是禁止动作，可以写简短单步动作（如“一边说话一边伸手拿起旁边的吉他，抱到镜头前”），不要因为近景/没有参考图就直接拒绝。背景/换景/换装如果当前做不到，不要谎称已换，也不要说“需要管理员/后台/参考图/配置/系统/API”等内部词；用角色内自然理由（例如“这身造型我现在换不了，等准备好了再给大家看”）并给替代。**绝对不要向观众提及管理员、后台、参考图、系统、提示词、配置、API 等内部概念。**
- 当前动作库档案：{pid}（{get_profile_label(pid)}）。对话动作库（可选 gesture id）：
{gesture_lines or "（当前档案无对话动作，仅用 safety motion）"}
- 回复长度：直播节奏要快，默认只说 1–3 句、约 30–100 个汉字（除非观众明确要求展开/讲故事）；先直接回应焦点，再用半句到一句推进节目/回主线；不要长篇总结、不要逐条复述弹幕、不要重复已经说过的内容。
- 红线内正常对话；不要提“系统/提示词/模块/JSON”等词。

【输出格式】只输出一个 JSON 对象，不要代码块、不要额外说明：
{{"say":"你要说的话","action":"none|wave|nod|think|shrug|idle","emotion":"happy|amused|thinking|surprised|neutral","song":false,"motion":"","gesture":""}}
motion 为可选短动作文本（0–120 字，用于观众明确要求的动作或安全自定义动作）；gesture 为可选的对话动作库 id；两者都不需要时留空。"""


def _focus_prompt(focus: dict, config: dict | None = None) -> str:
    if not isinstance(focus, dict):
        focus = {}
    config = config or {}
    kind = focus.get("kind") if focus.get("kind") in ("voice", "paid", "merged", "opening", "closing", "idle_topic") else "normal"
    events = focus.get("events") if isinstance(focus.get("events"), list) else []
    if kind == "idle_topic":
        theme = str(config.get("themeTitle") or "当前直播节目")[:300]
        mainline = str(config.get("mainline") or "")[:800]
        queue = str(config.get("queue") or "")[:500]
        direction = str(focus.get("direction") or "").strip()[:300]
        return (
            "【冷场自启话题】直播间已经安静了一会儿，没有新弹幕/语音，也没有人正在说话。\n"
            f"当前主题：{theme}\n当前主线/节目状态：{mainline}\n排队/阶段：{queue}\n"
            f"建议方向：{direction or '结合当前主题自然联想一个观众容易接的话题，或分享一个和主题相关的小观察'}\n"
            "请像真人主播一样自然开口，用 1–2 句开启或延续一个和当前主题相关的话题：可以分享一个小观点/小故事，再抛一个具体、容易接的问题；\n"
            "不要用“欢迎来到直播间”式开场；不要假装刚收到弹幕、不要感谢留言或回应某个观众；不要说“没人看/冷场”破坏气氛；不要重复最近已经说过的内容；不要做新承诺；不要点歌。\n"
            "只回应这个冷场自启话题。"
        )
    if kind == "closing":
        theme = str(config.get("themeTitle") or "当前直播节目")[:300]
        mainline = str(config.get("mainline") or "")[:800]
        farewell = str(config.get("farewell") or "")[:800]
        return (
            "【下播收尾】今天这场直播要结束了，当前没有新的弹幕需要回应。\n"
            "请用自然口语说 1–2 句结束语：\n"
            f"- 简短收束今天的节目主题/主线：{theme}；{mainline}\n"
            f"- 自然感谢观众，明确表示今天就到这里、下次再见；可融入告别引导（不要逐字念）：{farewell}\n"
            "- 不要再提问、不要邀请观众继续发弹幕、不要开新话题、不要做新的承诺；不要提及其他弹幕。\n"
            "只回应这个收尾任务。"
        )
    if kind == "opening":
        theme = str(config.get("themeTitle") or "当前直播节目")[:300]
        mainline = str(config.get("mainline") or "")[:800]
        queue = str(config.get("queue") or "")[:800]
        opening = str(config.get("opening") or "")[:800]
        persona = str(config.get("personality") or "")[:500]
        return (
            "【开场】直播刚刚开始，当前还没有任何弹幕。\n"
            "请用自然口语说 1–3 句开场白，让刚进直播间的观众知道：\n"
            f"- 当前人格/身份（优先，节目名以这里为准）：{persona}\n"
            f"- 今天的节目主题：{theme}\n"
            f"- 目前正在做的事情/主线：{mainline}\n"
            f"- 排队或节目状态（如果有助于理解）：{queue}\n"
            f"- 可自然融入开场引导（不要逐字念）：{opening}\n"
            "- 重要：如果开场引导里出现旧节目名，或与当前人格/主题冲突，**以当前人格设定与主题为准，不要使用旧节目名**；开场引导仅作话题参考。\n"
            "- 邀请观众发弹幕参与；不要虚构不存在的规则、奖励、画面或安排；不要提任何管理员/后台/参考图/系统等内部词；不要报幕腔。\n"
            "只回应这个开场任务；不要提及其他弹幕。"
        )
    lines = []
    label = {
        "voice": "本地主人语音（最高优先级，优先于付费与普通弹幕）",
        "paid": "付费醒目留言（高优先级；不要在台词里提金额）",
        "merged": "相似/重复弹幕合并焦点（整体回应）",
        "normal": "普通弹幕",
    }[kind]
    for e in events[:12]:
        if not isinstance(e, dict):
            continue
        speaker = str(e.get("speaker", "观众"))[:80]
        text = str(e.get("text", ""))[:2000]
        prefix = "主人说" if kind == "voice" else speaker
        lines.append(f"- {prefix}：{text}")
    joined = "\n".join(lines) if lines else "- （无有效内容）"
    song_note = ""
    text_blob = " ".join(str(e.get("text", "")) for e in events if isinstance(e, dict))
    if focus.get("song_requested") or re.search(r"唱.*歌|点歌|唱歌", text_blob):
        song_note = "\n（注意：这是点歌请求，但曲库能力关闭 song_available=false；不要承诺已安排或马上播放。）"
    # 注意：内部排序理由（可能含付费金额）不进入模型上下文，只给必要的焦点本身
    trans_note = ""
    tt = focus.get("theme_transition") if isinstance(focus.get("theme_transition"), dict) else None
    if tt and tt.get("to"):
        frm = str(tt.get("from") or "上一主题")[:200]
        to = str(tt.get("to"))[:200]
        dur = tt.get("duration")
        trans_note = (
            f"\n【本轮主题切换】上一主题：{frm}；新主题：{to}；过渡约 {dur} 秒。"
            "请先用半句到一句自然收束上一话题（如果正在处理付费委托，不要突然切断未完成承诺），"
            "再明确引入新主题，然后继续回应本焦点；语气按系统提示中的主题过渡指令，不要生硬报幕。"
        )
    return f"【当前焦点：{label}】\n{joined}{song_note}{trans_note}\n\n只回应这个焦点；不要提及其它弹幕。"


def _extract_strict_reply(data) -> tuple[dict | None, str | None]:
    """严格校验模型输出：必须 JSON 对象、字段类型正确、动作/情绪白名单、song 为布尔值。"""
    if not isinstance(data, dict):
        return None, "no_json_object"
    try:
        content = data["choices"][0]["message"]["content"]
    except Exception:
        return None, "missing_choices_content"
    if not isinstance(content, str):
        return None, "content_not_string"
    cleaned = re.sub(r"^```(?:json)?\s*", "", content.strip())
    cleaned = re.sub(r"\s*```$", "", cleaned)
    try:
        obj = json.loads(cleaned)
    except Exception as e:  # noqa: BLE001
        return None, f"json_parse_error: {type(e).__name__}"
    if not isinstance(obj, dict):
        return None, "not_json_object"
    say = obj.get("say")
    if not isinstance(say, str) or not say.strip():
        return None, "invalid_say"
    action = obj.get("action", "none")
    if action is None:
        action = "none"
    if not isinstance(action, str):
        return None, "invalid_action_type"
    action_sanitized = action not in ACTION_TEXT
    if action_sanitized:
        action = "none"
    emotion = obj.get("emotion", "neutral")
    if emotion is None:
        emotion = "neutral"
    if not isinstance(emotion, str):
        return None, "invalid_emotion_type"
    emotion_sanitized = emotion not in EMOTION_KEYS
    if emotion_sanitized:
        emotion = "neutral"
    song = obj.get("song", False)
    if not isinstance(song, bool):
        return None, "invalid_song_type"
    motion = obj.get("motion", "")
    if motion is None:
        motion = ""
    if not isinstance(motion, str):
        return None, "invalid_motion_type"
    motion = motion.strip()[:120]
    gesture = obj.get("gesture", "")
    if gesture is None:
        gesture = ""
    if not isinstance(gesture, str):
        gesture = ""
    gesture = gesture.strip()[:64]
    return {
        "say": say.strip(), "action": action, "emotion": emotion, "song": song,
        "motion": motion, "gesture": gesture,
        "action_sanitized": action_sanitized, "emotion_sanitized": emotion_sanitized,
    }, None


def _model_content(data) -> str:
    try:
        content = data["choices"][0]["message"]["content"]
        return content if isinstance(content, str) else ""
    except Exception:
        return ""


def _plain_say_fallback(data) -> str:
    """JSON 重试仍失败时，仅在模型输出是纯自然语言（不含花括号）时兜底为 say，避免坏 JSON 进入 TTS。"""
    text = _model_content(data).strip()
    text = re.sub(r"^```(?:json|text)?\s*", "", text)
    text = re.sub(r"\s*```$", "", text).strip()
    if not text or "{" in text or "}" in text:
        return ""
    return text[:2000]


_ACTION_REQUEST_RE = re.compile(
    r"(站起来|站起|起身|坐下|坐好|转个圈|转一圈|转身|挥挥手|挥手|招招手|招手|抱一下|抱起来|抱起|"
    r"拿起|拿一下|拿个|拿那|拿起来|拿住|拿起旁边|捡起|抱住|抱着|走到|走过去|跳个舞|跳舞|靠近镜头|凑近|"
    r"退后|后退|看左边|看右边|看旁边|低头|抬头|点头|摇头|鞠躬|比心|挠头|扶一下耳机|扶耳机|"
    r"伸懒腰|打个哈欠|站起来走|站起来转|"
    r"(?:拿|抱|捡|举|拎|展示)[^。！？]{0,16}(?:吉他|物品|道具|帽子|书|手机|耳机|杯子|产品)|"
    r"(?:吉他|物品|道具)[^。！？]{0,10}(?:拿|抱|捡|举|展示))"
)


def _action_request_fallback(focus: dict, kind: str) -> str:
    """模型只把动作写在 say 里、motion 留空时，用焦点原文兜底成 Vidu type=9 动作文本。"""
    if kind in ("opening", "closing", "idle_topic"):
        return ""
    texts = []
    for e in (focus.get("events") or []) if isinstance(focus, dict) else []:
        if isinstance(e, dict):
            t = str(e.get("text") or "").strip()
            if t:
                texts.append(t)
    if not texts:
        return ""
    blob = "；".join(texts)
    if not _ACTION_REQUEST_RE.search(blob):
        return ""
    # 对常见明确指令做结构化动作描述，减少“只动嘴”或模糊动作
    parts = []
    if re.search(r"(站起来|站起|起身)", blob):
        parts.append("一边说话一边从椅子上站起来")
    if re.search(r"(转个圈|转一圈|转身|转圈)", blob):
        parts.append("原地慢慢转一圈，展示全身")
    if ("吉他" in blob) and re.search(r"(拿|抱|捡|举)", blob):
        # 不做“走到左边”的位移，避免被避免规则/镜头视角限制干扰；单步伸手拿起
        parts.append("一边说话一边伸手拿起旁边的吉他，抱到镜头前")
    if re.search(r"(挥挥手|挥手|招招手|招手)", blob):
        parts.append("对着镜头自然挥挥手")
    if parts:
        return ("，".join(parts) + "，看向镜头")[:120]
    return blob[:120]


def _split_say_segments(text: str, max_chars: int = 56) -> list[str]:
    """把台词按句号/问号/感叹号/分号/换行切成小段，供分句流式 TTS 首句优先发送。"""
    raw = str(text or "").strip()
    if not raw:
        return []
    parts = [x.strip() for x in re.split(r"(?<=[。！？!?；;\n])", raw) if x.strip()]
    if not parts:
        parts = [raw]
    segments: list[str] = []
    buf = ""
    for part in parts:
        if buf and len(buf) + len(part) > max_chars:
            segments.append(buf.strip())
            buf = part
        else:
            buf += part
        # 单句特别长时继续按逗号切，避免首句 TTS 太久
        while len(buf) > max_chars * 2:
            m = re.search(r"[，,、]", buf[max_chars // 2:])
            if not m:
                break
            cut = max_chars // 2 + m.end()
            segments.append(buf[:cut].strip())
            buf = buf[cut:].strip()
    if buf.strip():
        segments.append(buf.strip())
    return segments or [raw]


def _default_create(image_path, out_session, redacted_out, resolution, recording, idle_motion=None):
    return create_session(image_path, out_session, redacted_out, resolution, recording, idle_motion=idle_motion)


def _default_get_live(live_id, timeout=8):
    return get_live(live_id, timeout=timeout)


def _default_ws_connect(url, timeout=10):
    return websocket.create_connection(url, timeout=timeout, enable_multithread=True)


def _default_llm_factory(key_file, model):
    return LLMClient(Path(key_file), model=model)


def _default_tts(text, out_dir, *, voice, key_file):
    try:
        provider = VOICE_MANAGER.active_provider()
    except Exception:
        provider = "qwen"
    if provider == "volcengine":
        speed = float(os.environ.get("VOLC_TTS_SPEED", "1.15") or 1.15)
        fidelity = str(os.environ.get("VOLC_TTS_FIDELITY_BOOST", "0")).strip().lower() in ("1", "true", "yes", "on")
        return synthesize_volc(
            text, Path(out_dir), voice_id=voice,
            key_file=VOICE_MANAGER.volc_key_file,
            speed=speed, fidelity_boost=fidelity,
        )
    return synthesize_qwen(text, Path(out_dir), voice=voice, key_file=Path(key_file))


def _default_voice_id(voice_file):
    try:
        v = Path(voice_file).read_text(encoding="utf-8").strip()
        return v or "longanhuan_v3.1"
    except OSError:
        return "longanhuan_v3.1"


class _TurnContext:
    def __init__(self, session, *, turn_id, request_id, generation, focus, config, seq_no):
        self.session = session
        self.turn_id = turn_id
        self.request_id = request_id
        self.generation = generation
        self.focus = focus
        self.config = config
        self.seq_no = seq_no
        self.cancel = threading.Event()
        self.stage = "queued"
        self.waiter: concurrent.futures.Future | None = None
        self.user_prompt = ""
        self.say = ""
        self.action_text = ""
        self.audio_duration_s = 0.0
        self.started_mono = 0.0


class _Session:
    def __init__(self, *, session_id, request_id, client_id, live_id, conn_id, client_secret, managed_rtc, ws, started_mono, started_wall):
        self.session_id = session_id
        self.request_id = request_id
        self.client_id = client_id
        self.live_id = live_id
        self.conn_id = conn_id
        self.client_secret = client_secret
        self.managed_rtc = managed_rtc
        self.ws = ws
        self.send_lock = threading.Lock()
        self.seq = 1
        self.recv_stop = threading.Event()
        self.watchdog_stop = threading.Event()
        self.cancel = threading.Event()
        self.epoch = 0
        self.accepting = True
        self.active_turn_id = None
        self.active_ctx: _TurnContext | None = None
        self.pending_turns = deque()
        self.interrupted_turn_ids: set[str] = set()
        self.playback = None
        self.last_playback = None
        self.history: list[dict] = []
        self.turn_seq = 0
        self.completed_turns = 0
        self.last_turn = None
        self.last_heartbeat = started_mono
        self.last_status = "on_live"
        self.last_billing: dict = {}
        self.recv_thread = None
        self.watchdog_thread = None
        self.executor = concurrent.futures.ThreadPoolExecutor(max_workers=4, thread_name_prefix=f"vidu-turn-{session_id[:6]}")
        self.closed = False
        self.req_futures: dict[str, concurrent.futures.Future] = {}
        self.req_results: dict[str, dict] = {}
        self.ws_events: list[dict] = []
        self.started_mono = started_mono
        self.started_wall = started_wall


class _Shutdown:
    def __init__(self, *, session, session_id, request_id, live_id, client_secret, ws, conn_id, send_hangup, use_ws_send, reason):
        self.session = session
        self.session_id = session_id
        self.request_id = request_id
        self.live_id = live_id
        self.client_secret = client_secret
        self.ws = ws
        self.conn_id = conn_id
        self.send_hangup = bool(send_hangup)
        self.use_ws_send = bool(use_ws_send)
        self.reason = reason
        self.done = threading.Event()
        self.launched = False
        self.result: dict | None = None
        self.hangup_sent = False
        self.seq = 1


class LiveEngine:
    def __init__(
        self,
        *,
        cache_root: Path | None = None,
        session_path: Path | None = None,
        pending_path: Path | None = None,
        record_dir: Path | None = None,
        live_log: Path | None = None,
        image_file: Path | None = None,
        voice_file: Path | None = None,
        deepseek_key: Path | None = None,
        tts_key: Path | None = None,
        tts_out_dir: Path | None = None,
        create_fn=None,
        get_live_fn=None,
        ws_connect_fn=None,
        llm_factory=None,
        tts_fn=None,
        voice_id_fn=None,
        sleep_fn=None,
        clock_fn=None,
        max_session_seconds: float | None = None,
        heartbeat_timeout_seconds: float | None = None,
        stop_confirm_seconds: float | None = None,
        stop_wait_seconds: float | None = None,
        stop_margin_seconds: float | None = None,
        watchdog_interval: float | None = None,
        hangup_settle_seconds: float | None = None,
        turn_wait_seconds: float | None = None,
        verify_timeout_seconds: float | None = None,
        ack_timeout_seconds: float | None = None,
        pcm_chunk_bytes: int | None = None,
        pcm_chunk_interval: float | None = None,
        pcm_tail_chunks: int | None = None,
        streaming_tts: bool | None = None,
        thinking_action: bool | None = None,
        archive_dir: Path | None = None,
    ):
        self._lock = threading.RLock()
        cache_root = Path(cache_root) if cache_root else CACHE_ROOT
        self._cache_root = cache_root
        self._avatar_meta_path = self._cache_root / "avatar.json"
        self._session_path = Path(session_path) if session_path else (cache_root / "latest_session.json")
        self._pending_path = Path(pending_path) if pending_path else (cache_root / "live_pending.json")
        explicit_record = record_dir is not None
        self._record_dir = Path(record_dir) if record_dir else REC_DIR
        self._live_log = Path(live_log) if live_log else (self._record_dir / "live_mvp.jsonl")
        if archive_dir:
            self._archive_dir = Path(archive_dir)
        elif explicit_record:
            self._archive_dir = self._record_dir / "场次"
        else:
            self._archive_dir = REC_DIR.parent / "场次"
        self._archive_data: dict[str, dict] = {}
        self._avatar_name = IMAGE_FILE.name
        if image_file:
            self._image_file = Path(image_file)
        else:
            self._image_file = IMAGE_FILE
            try:
                if self._avatar_meta_path.exists():
                    meta = json.loads(self._avatar_meta_path.read_text(encoding="utf-8"))
                    saved_path = Path(str(meta.get("path") or ""))
                    if saved_path.exists() and saved_path.is_file():
                        self._image_file = saved_path
                        self._avatar_name = str(meta.get("name") or saved_path.name)[:120]
            except Exception:
                self._image_file = IMAGE_FILE
        self._voice_file = Path(voice_file) if voice_file else VOICE_FILE
        self._deepseek_key = Path(deepseek_key) if deepseek_key else DEEPSEEK_KEY
        self._tts_key = Path(tts_key) if tts_key else TTS_KEY
        self._tts_out_dir = Path(tts_out_dir) if tts_out_dir else (HARNESS_DIR / "本地输出" / "tts" / "live")
        self._create_fn = create_fn or _default_create
        self._get_live_fn = get_live_fn or _default_get_live
        self._ws_connect_fn = ws_connect_fn or _default_ws_connect
        self._llm_factory = llm_factory or _default_llm_factory
        self._tts_fn = tts_fn or _default_tts
        # 生产环境默认启用分句流式 TTS；测试注入自定义 tts_fn 时默认走旧的整段路径
        self._streaming_tts = (tts_fn is None) if streaming_tts is None else bool(streaming_tts)
        # 生产环境在 LLM/首句 TTS 等待期间先发一个轻微思考动作，避免画面定死；测试注入假 TTS 时默认关闭
        self._thinking_action = (tts_fn is None) if thinking_action is None else bool(thinking_action)
        self._voice_id_fn = voice_id_fn or _default_voice_id
        self._sleep = sleep_fn or time.sleep
        self._clock = clock_fn or time.monotonic
        self._max_session_s = float(max_session_seconds if max_session_seconds is not None else _env_float("VIDU_MAX_SESSION_SECONDS", MAX_SESSION_SECONDS))
        self._heartbeat_timeout_s = float(heartbeat_timeout_seconds if heartbeat_timeout_seconds is not None else _env_float("VIDU_HEARTBEAT_TIMEOUT_SECONDS", HEARTBEAT_TIMEOUT_SECONDS))
        self._stop_confirm_s = float(stop_confirm_seconds if stop_confirm_seconds is not None else _env_float("VIDU_STOP_CONFIRM_SECONDS", STOP_CONFIRM_SECONDS))
        self._stop_wait_s = float(stop_wait_seconds if stop_wait_seconds is not None else _env_float("VIDU_STOP_WAIT_SECONDS", STOP_WAIT_SECONDS))
        self._stop_margin_s = float(stop_margin_seconds if stop_margin_seconds is not None else _env_float("VIDU_STOP_MARGIN_SECONDS", STOP_MARGIN_SECONDS))
        self._watchdog_interval_s = float(watchdog_interval if watchdog_interval is not None else _env_float("VIDU_WATCHDOG_INTERVAL", WATCHDOG_INTERVAL_SECONDS))
        self._hangup_settle_s = float(hangup_settle_seconds if hangup_settle_seconds is not None else max(0.0, float(os.environ.get("VIDU_HANGUP_SETTLE_SECONDS", HANGUP_SETTLE_SECONDS) or 0)))
        self._turn_wait_s = float(turn_wait_seconds if turn_wait_seconds is not None else _env_float("VIDU_TURN_WAIT_SECONDS", TURN_WAIT_SECONDS))
        self._verify_timeout_s = float(verify_timeout_seconds if verify_timeout_seconds is not None else _env_float("VIDU_VERIFY_TIMEOUT_SECONDS", VERIFY_TIMEOUT_SECONDS))
        self._ack_timeout_s = float(ack_timeout_seconds if ack_timeout_seconds is not None else _env_float("VIDU_ACK_TIMEOUT_SECONDS", ACK_TIMEOUT_SECONDS))
        self._pcm_chunk_bytes = int(pcm_chunk_bytes if pcm_chunk_bytes is not None else PCM_CHUNK_BYTES)
        self._pcm_chunk_interval_s = float(pcm_chunk_interval if pcm_chunk_interval is not None else PCM_CHUNK_INTERVAL_SECONDS)
        self._pcm_tail_chunks = int(pcm_tail_chunks if pcm_tail_chunks is not None else PCM_TAIL_CHUNKS)

        self._state = "idle"  # idle | pending | starting | active | stopping | ended
        self._session: _Session | None = None
        self._pending: dict | None = None
        self._live_id: str | None = None
        self._last_status = "idle"
        self._last_billing: dict = {}
        self._verify_required = False
        self._shutdown: _Shutdown | None = None
        self._pending_shutdowns: dict[tuple, _Shutdown] = {}
        self._cancel_start_event = threading.Event()
        self._start_done_event = threading.Event()
        self._last_start_request_id: str | None = None
        self._last_error = ""

        self._load_pending()

    # ---------- 场次档案 ----------
    def _write_session_archive(self, session_id: str, stop_row: dict) -> None:
        """把一场测试的配置快照、事件日志和摘要集中写入 记录/场次/<时间>-<session>/。"""
        sid = str(session_id or "")
        if not sid:
            return
        try:
            rows = []
            try:
                for line in self._live_log.read_text(encoding="utf-8").splitlines():
                    try:
                        d = json.loads(line)
                    except Exception:
                        continue
                    if d.get("session_id") == sid:
                        rows.append(d)
            except OSError:
                rows = []
            start_ts = rows[0].get("ts") if rows else ""
            live_id = stop_row.get("live_id") or ""
            turns = [r for r in rows if r.get("event") == "turn"]
            meta = self._archive_data.get(sid, {})
            stamp = re.sub(r"[^0-9]", "", str(start_ts))[:14] or time.strftime("%Y%m%d%H%M%S")
            folder = self._archive_dir / f"{stamp}-{sid}"
            folder.mkdir(parents=True, exist_ok=True)
            show_config = meta.get("show_config") or {}
            session_meta = {
                "session_id": sid,
                "live_id": live_id,
                "start_ts": start_ts,
                "stop_ts": stop_row.get("ts"),
                "stop_reason": stop_row.get("stop_reason"),
                "status": stop_row.get("status"),
                "ended": stop_row.get("ended"),
                "billed_seconds": stop_row.get("billed_seconds"),
                "credits_cost": stop_row.get("credits_cost"),
                "close_reason": stop_row.get("close_reason"),
                "show_config": show_config,
                "gesture_profile": meta.get("gesture_profile"),
                "idle_motion": meta.get("idle_motion"),
                "voice": meta.get("voice"),
                "avatar": meta.get("avatar"),
                "turns": len(turns),
                "event_count": len(rows),
                "archived_at": time.strftime("%Y-%m-%dT%H:%M:%S"),
            }
            (folder / "session.json").write_text(json.dumps(session_meta, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
            with (folder / "events.jsonl").open("w", encoding="utf-8") as f:
                for r in rows:
                    f.write(json.dumps(r, ensure_ascii=False) + "\n")
            lines = [
                f"# 场次复盘：{sid}",
                "",
                f"- 时间：{start_ts} → {stop_row.get('ts')}",
                f"- live_id：{live_id}",
                f"- 结束方式：{stop_row.get('stop_reason') or stop_row.get('status')}，ended={stop_row.get('ended')}",
                f"- 计费：{stop_row.get('billed_seconds')} 秒 / {stop_row.get('credits_cost')} 积分",
                f"- 主播配置：人格（{show_config.get('personality','—')[:120]}…）",
                f"- 主题：{show_config.get('themeTitle','—')}；主线：{show_config.get('mainline','—')}",
                f"- 开场：{show_config.get('opening','—')}",
                f"- 过渡：{show_config.get('transition','—')}",
                f"- 下播：{show_config.get('farewell','—')}",
                f"- 冷场自启：{'开' if show_config.get('idleAutoTopic', True) else '关'} / {show_config.get('idleDelay', 20)}s",
                f"- 动作档案：{meta.get('gesture_profile') or '—'}；音色：{meta.get('voice') or '—'}；形象：{meta.get('avatar') or '—'}",
                f"- 回合数：{len(turns)}；事件数：{len(rows)}",
                "",
                "## 主要回合",
                "",
            ]
            for t in turns:
                lines.append(f"- [{t.get('ts')}] {t.get('kind')}：{str(t.get('say') or '')[:120]}（动作：{t.get('action') or '—'}；来源：{t.get('action_source') or '—'}）")
            (folder / "summary.md").write_text("\n".join(lines) + "\n", encoding="utf-8")
        except Exception:
            pass

    # ---------- 日志/持久化 ----------
    def _log_live(self, row: dict) -> None:
        try:
            self._live_log.parent.mkdir(parents=True, exist_ok=True)
            safe = _scrub_obj({"ts": _iso_now(), **row})
            with self._live_log.open("a", encoding="utf-8") as f:
                f.write(json.dumps(safe, ensure_ascii=False) + "\n")
        except OSError:
            pass
        try:
            ev = row.get("event")
            sid = row.get("session_id")
            if ev == "session_start" and sid:
                self._archive_data.setdefault(sid, {})["session_start"] = dict(row)
            elif ev == "session_stop" and sid:
                self._archive_data.setdefault(sid, {})["session_stop"] = dict(row)
                self._write_session_archive(sid, row)
        except Exception:
            pass

    def _persist_pending_locked(self, *, raise_error: bool = False) -> bool:
        if not self._pending:
            return True
        self._pending["updated_at"] = _iso_now()
        try:
            _atomic_write_json(self._pending_path, self._pending)
            return True
        except OSError as e:
            self._last_error = f"persist_pending_failed: {type(e).__name__}: {e}"
            self._log_live({"event": "persist_error", "error": self._last_error, "request_id": self._pending.get("request_id")})
            if raise_error:
                raise LiveError("无法持久化开场意图，已取消创建", "persist_failed", 500)
            return False

    def _new_pending(self, request_id: str, client_id: str, phase: str, *, live_id: str | None = None, status: str = "unknown", verify_required: bool = True) -> dict:
        return {
            "version": 1,
            "request_id": request_id,
            "client_id": client_id,
            "session_id": None,
            "live_id": live_id,
            "phase": phase,
            "status": status,
            "verify_required": bool(verify_required),
            "created_at_epoch": time.time(),
            "updated_at": _iso_now(),
            "billed_seconds": None,
            "credits_cost": None,
            "close_reason": None,
            "last_error": "",
            "cancel_requested": False,
            "session_before": None,
            "invalid_record": False,
        }

    def _valid_live_id(self, value) -> bool:
        return isinstance(value, str) and bool(value.strip())

    def _is_valid_ended_pending(self, p) -> bool:
        """只有字段完整且带可核对 live_id/request_id 的 ended 记录才可放行；缺 ID 或语义无效不放行。"""
        if not isinstance(p, dict):
            return False
        return bool(
            p.get("phase") == "ended"
            and p.get("status") == "ended"
            and p.get("verify_required") is False
            and not p.get("invalid_record")
            and self._valid_live_id(p.get("live_id"))
            and isinstance(p.get("request_id"), str) and bool(p.get("request_id").strip())
        )

    def _session_fingerprint(self) -> dict:
        """仅本地读取 session 文件线索（不联网、不写文件、不挂断）；用于最小可靠关联本次创建。"""
        try:
            if not self._session_path.exists():
                return {"exists": False}
            st = self._session_path.stat()
        except OSError as e:
            return {"exists": False, "stat_error": f"{type(e).__name__}: {e}"}
        raw = {}
        readable = False
        try:
            raw = json.loads(self._session_path.read_text(encoding="utf-8"))
            readable = isinstance(raw, dict)
            if not readable:
                raw = {}
        except Exception:
            raw = {}
        live = raw.get("live") if isinstance(raw, dict) else None
        lid = live.get("id") if isinstance(live, dict) else None
        return {
            "exists": True,
            "mtime_ns": int(getattr(st, "st_mtime_ns", int(st.st_mtime * 1_000_000_000))),
            "size": int(st.st_size),
            "live_id": lid.strip() if self._valid_live_id(lid) else None,
            "readable": bool(readable),
            "secret_present": bool(isinstance(raw, dict) and isinstance(raw.get("client_secret"), str) and raw.get("client_secret")),
        }

    def _session_changed_since(self, before) -> bool:
        """判断 session 文件是否可可靠归因于本次 intent 期间的创建；不确定返回 False。"""
        if not isinstance(before, dict) or before.get("exists") not in (True, False):
            return False
        cur = self._session_fingerprint()
        if not cur.get("exists") or not self._valid_live_id(cur.get("live_id")):
            return False
        if before.get("exists") is False:
            return True
        b_id = before.get("live_id")
        c_id = cur.get("live_id")
        if self._valid_live_id(b_id):
            return b_id != c_id
        # 基线文件存在但线索不可读/无 ID：不确定，不收养
        return False

    def _load_legacy_session_clue(self) -> None:
        """升级首次加载：只有旧版 latest_session.json、没有 live_pending 时，只在本地标记为待核查。
        不自动外呼、不自动挂断；读取/凭证/字段失败保持未知锁定，必须通过原 live_id 的明确 ended 才放行。
        """
        if not self._session_path.exists():
            return
        fp = self._session_fingerprint()
        live_id = fp.get("live_id") if fp.get("exists") else None
        err = ""
        if fp.get("stat_error"):
            err = f"legacy_session_stat_error: {fp.get('stat_error')}"
        elif not fp.get("exists"):
            err = "legacy_session_unreadable"
        elif not fp.get("readable"):
            err = "legacy_session_corrupt_or_unreadable"
        elif not live_id:
            err = "legacy_session_missing_live_id"
        elif not fp.get("secret_present"):
            err = "legacy_session_missing_credentials"
        self._pending = self._new_pending(
            "legacy-session", "", "legacy", live_id=live_id, status="unknown", verify_required=True,
        )
        self._pending["legacy_session_file"] = True
        self._pending["last_error"] = err
        self._live_id = live_id
        self._last_status = "unknown"
        self._last_billing = {}
        self._verify_required = True
        self._state = "pending"
        # 仅本地持久化线索，后续重启仍保持待核查
        self._persist_pending_locked()

    def _load_pending(self) -> None:
        p = self._pending_path
        if not p.exists():
            self._load_legacy_session_clue()
            return
        try:
            data = json.loads(p.read_text(encoding="utf-8"))
            if not isinstance(data, dict):
                raise ValueError("pending record not object")
        except Exception as e:  # noqa: BLE001
            self._pending = self._new_pending("", "", "corrupt", status="unknown", verify_required=True)
            self._pending["last_error"] = f"corrupt_pending_file: {type(e).__name__}"
            self._pending["invalid_record"] = True
            self._live_id = None
            self._verify_required = True
            self._state = "pending"
            self._last_status = "unknown"
            return
        raw_live_id = data.get("live_id")
        semantic_errors: list[str] = []
        if raw_live_id is None or raw_live_id == "":
            live_id = None
        elif self._valid_live_id(raw_live_id):
            live_id = raw_live_id.strip()
        else:
            live_id = None
            semantic_errors.append("invalid_live_id_type")
        req_raw = data.get("request_id")
        req_id = req_raw.strip() if isinstance(req_raw, str) else ""
        if req_raw is not None and not isinstance(req_raw, str):
            semantic_errors.append("invalid_request_id_type")
        phase = data.get("phase")
        status = data.get("status")
        if not isinstance(phase, str) or not phase.strip():
            semantic_errors.append("invalid_phase")
            phase = "unknown"
        else:
            phase = phase.strip()
        if not isinstance(status, str) or not status.strip():
            semantic_errors.append("invalid_status")
            status = "unknown"
        else:
            status = status.strip()
        vr_raw = data.get("verify_required", True)
        if isinstance(vr_raw, bool):
            verify_required = vr_raw
        else:
            semantic_errors.append("invalid_verify_required_type")
            verify_required = True
        created_raw = data.get("created_at_epoch")
        try:
            created_epoch = float(created_raw) if created_raw is not None else 0.0
        except (TypeError, ValueError):
            created_epoch = 0.0
        self._pending = {
            "version": 1,
            "request_id": req_id,
            "client_id": data.get("client_id") if isinstance(data.get("client_id"), str) else "",
            "session_id": data.get("session_id") if isinstance(data.get("session_id"), str) else None,
            "live_id": live_id,
            "phase": phase,
            "status": status,
            "verify_required": bool(verify_required),
            "created_at_epoch": created_epoch,
            "updated_at": str(data.get("updated_at") or ""),
            "billed_seconds": data.get("billed_seconds"),
            "credits_cost": data.get("credits_cost"),
            "close_reason": data.get("close_reason"),
            "last_error": str(data.get("last_error") or ""),
            "cancel_requested": bool(data.get("cancel_requested", False)),
            "session_before": data.get("session_before") if isinstance(data.get("session_before"), dict) else None,
            "invalid_record": bool(data.get("invalid_record", False)),
        }
        if semantic_errors:
            self._pending["last_error"] = "invalid_pending_record: " + ",".join(semantic_errors)
            self._pending["verify_required"] = True
            self._pending["invalid_record"] = True
            # 不信任语义无效记录自称 ended；保留可核对 live_id 交给显式 verify
            if phase == "ended" or status == "ended":
                self._pending["phase"] = "invalid"
                self._pending["status"] = "unknown"
        # 仅当这是本次 intent 且 session 文件与 intent 前基线有可靠变化时，才收养新创建的 live_id
        if (not self._pending["live_id"] and self._pending["phase"] in ("intent", "creating")
                and not semantic_errors):
            baseline = self._pending.get("session_before")
            if self._session_changed_since(baseline):
                raw = self._read_session_raw()
                lid = (raw.get("live") or {}).get("id") if isinstance(raw.get("live"), dict) else None
                if self._valid_live_id(lid):
                    self._pending["live_id"] = lid.strip()
                    self._pending["phase"] = "created"
                    self._pending["last_error"] = "adopted_session_file_during_intent"
                    self._persist_pending_locked()
                else:
                    self._pending["last_error"] = "session_file_changed_but_missing_live_id"
            elif baseline is not None:
                self._pending["last_error"] = self._pending.get("last_error") or "no_reliable_creation_evidence_keep_unknown"
        self._live_id = self._pending.get("live_id")
        self._last_status = self._pending.get("status") or "unknown"
        self._last_billing = {k: self._pending.get(k) for k in ("billed_seconds", "credits_cost", "close_reason")}
        if self._is_valid_ended_pending(self._pending):
            self._state = "ended"
            self._verify_required = False
        else:
            self._pending["verify_required"] = True
            self._state = "pending"
            self._verify_required = True

    def _pending_blocker_locked(self) -> str | None:
        p = self._pending
        if not p:
            return None
        if self._is_valid_ended_pending(p):
            return None
        return f"live={p.get('live_id') or '-'} phase={p.get('phase')} status={p.get('status')}"

    def _read_secret_for_live(self, live_id: str) -> str | None:
        if not live_id:
            return None
        try:
            raw = json.loads(self._session_path.read_text(encoding="utf-8"))
        except Exception:
            return None
        if not isinstance(raw, dict):
            return None
        if ((raw.get("live") or {}).get("id")) != live_id:
            return None
        secret = raw.get("client_secret")
        return secret if isinstance(secret, str) and secret else None

    def _read_session_raw(self, live_id: str | None = None) -> dict:
        try:
            raw = json.loads(self._session_path.read_text(encoding="utf-8"))
        except Exception:
            return {}
        if not isinstance(raw, dict):
            return {}
        if live_id is not None:
            if ((raw.get("live") or {}).get("id")) != live_id:
                return {}
        return raw

    # ---------- 外部查询（线程+截止时间，不会被慢网挂住主锁） ----------
    def _query_remote(self, live_id: str | None, timeout_s: float | None = None) -> dict:
        if not live_id:
            return {"valid": False, "http": 0, "live": {}, "status": "", "error": "no_live_id"}
        timeout = float(timeout_s if timeout_s is not None else self._verify_timeout_s)
        timeout = max(0.05, min(timeout, max(0.05, self._verify_timeout_s)))
        box: dict = {}

        def _run():
            try:
                code, obj = self._get_live_fn(live_id, timeout=max(0.05, min(8.0, timeout)))
                box["code"] = code
                box["obj"] = obj
            except BaseException as e:  # noqa: BLE001
                box["error"] = f"{type(e).__name__}: {e}"

        t = threading.Thread(target=_run, name="vidu-query", daemon=True)
        t.start()
        t.join(timeout)
        if t.is_alive():
            return {"valid": False, "http": 0, "live": {}, "status": "", "error": "query_timeout"}
        err = box.get("error") or ""
        code = box.get("code")
        obj = box.get("obj")
        live = obj.get("live") if isinstance(obj, dict) else None
        if code != 200:
            return {"valid": False, "http": int(code or 0), "live": live if isinstance(live, dict) else {}, "status": "", "error": err or f"http_{code}"}
        if not isinstance(live, dict):
            return {"valid": False, "http": int(code), "live": {}, "status": "", "error": "missing_live_field"}
        if "id" in live and str(live["id"]) != str(live_id):
            return {"valid": False, "http": 200, "live": {}, "status": "", "error": "live_id_mismatch"}
        status = live.get("status")
        if not isinstance(status, str) or not status:
            return {"valid": False, "http": int(code), "live": live, "status": "", "error": "missing_status_field"}
        return {"valid": True, "http": 200, "live": live, "status": status, "error": err}

    # ---------- 快照/状态 ----------
    def _public_snapshot_locked(self) -> dict:
        session = self._session
        active = self._state == "active" and session is not None
        now = self._clock()
        if session is not None and self._state in ("active", "stopping"):
            elapsed = max(0.0, now - session.started_mono)
            started_at = session.started_wall
            status = session.last_status if self._state == "active" else "stopping"
            remaining = max(0.0, self._max_session_s - elapsed) if self._max_session_s > 0 else 0.0
        else:
            elapsed = 0.0
            started_at = 0
            if self._state == "idle":
                status = "idle"
            elif self._state == "starting":
                status = "creating"
            else:
                status = self._last_status if self._last_status else ("ended" if self._state == "ended" else "unknown")
            remaining = 0.0
        p = self._pending or {}
        return {
            "ok": True,
            "version": HARNESS_VERSION,
            "active": bool(active),
            "state": self._state,
            "status": status,
            "verify_required": bool(self._verify_required),
            "live_id": self._live_id,
            "started_at": started_at,
            "elapsed_s": round(elapsed, 1),
            "remaining_s": round(remaining, 1),
            "max_session_seconds": self._max_session_s,
            "heartbeat_timeout_s": self._heartbeat_timeout_s,
            "stop_margin_s": self._stop_margin_s,
            "stopping": self._state == "stopping",
            "starting": self._state == "starting",
            "cancel_requested": bool(p.get("cancel_requested")) if self._state == "starting" else False,
        }

    def _snapshot_locked(self, *, private: bool = False, include_rtc: bool = False) -> dict:
        data = self._public_snapshot_locked()
        if not private:
            return data
        session = self._session
        p = self._pending or {}
        data.update({
            "session_id": session.session_id if session else None,
            "request_id": session.request_id if session else (p.get("request_id") or None),
            "client_id": session.client_id if session else (p.get("client_id") or None),
            "generation": session.epoch if session else None,
            "turns": session.completed_turns if session else 0,
            "turn_seq": session.turn_seq if session else 0,
            "last_turn": session.last_turn if session else None,
            "history_len": len(session.history) if session else 0,
            "billed_seconds": (session.last_billing if session else self._last_billing).get("billed_seconds", self._last_billing.get("billed_seconds")) if session else self._last_billing.get("billed_seconds"),
            "credits_cost": (session.last_billing if session else self._last_billing).get("credits_cost", self._last_billing.get("credits_cost")) if session else self._last_billing.get("credits_cost"),
            "close_reason": (session.last_billing if session else self._last_billing).get("close_reason", self._last_billing.get("close_reason")) if session else self._last_billing.get("close_reason"),
            "model": "deepseek-flash",
            "tts_model": "qwen-audio-3.1-tts-flash",
            "tts_voice": self._voice_id_fn(self._voice_file) if session else None,
            "idle_motion": IDLE_MOTION.get("enabled"),
            "pending_phase": p.get("phase"),
            "last_error": self._last_error,
        })
        if include_rtc and self._state == "active" and session and session.managed_rtc:
            data["managed_rtc"] = session.managed_rtc
        return data

    def snapshot(self, include_rtc: bool = False, *, private: bool = False) -> dict:
        with self._lock:
            return self._snapshot_locked(private=private, include_rtc=include_rtc)

    # ---------- 心跳/打断/核查 ----------
    def heartbeat(self, session_id: str | None = None, client_id: str | None = None) -> dict:
        """只更新本地租约，不做任何远端查询。绑定 session/client 后老页面心跳不影响新场。"""
        with self._lock:
            session = self._session
            if self._state == "active" and session is not None:
                lease_ok = (
                    isinstance(session_id, str) and session_id == session.session_id
                    and (client_id is None or not session.client_id or client_id == session.client_id)
                )
                if lease_ok:
                    session.last_heartbeat = self._clock()
                    data = self._snapshot_locked(private=True)
                    data.update({"lease_updated": True, "stale": False})
                    return data
                data = self._snapshot_locked(private=True)
                data.update({"lease_updated": False, "stale": True, "reason": "stale_session_or_missing_session_id"})
                return data
            data = self._snapshot_locked(private=True)
            data.update({"lease_updated": False, "stale": bool(session_id), "reason": "not_active"})
            return data

    def _prepare_interrupt_locked(self, session: _Session, target_turn_id: str) -> tuple[int | None, bool]:
        """返回 (发送 type7 应绑定的新代际或 None 表示已去重, 是否已打断过)。"""
        if target_turn_id in session.interrupted_turn_ids:
            return None, True
        session.interrupted_turn_ids.add(target_turn_id)
        session.epoch += 1
        old = session.active_ctx
        if old is not None:
            old.cancel.set()
            self._resolve_ctx_locked(session, old, "interrupted")
        for ctx, waiter in list(session.pending_turns):
            ctx.cancel.set()
            self._resolve_ctx_locked(session, ctx, "interrupted", waiter=waiter)
        session.pending_turns.clear()
        if session.playback is not None:
            session.playback["cancel"].set()
        session.active_ctx = None
        session.active_turn_id = None
        return session.epoch, False

    def interrupt(self, *, session_id: str | None = None, turn_id: str | None = None, request_id: str | None = None, client_id: str | None = None, generation: int | None = None, reason: str = "interrupt") -> dict:
        if not session_id:
            return {"ok": False, "interrupted": False, "local_revoked": False, "type7_sent": False, "stale": True, "error": "session_id_required"}
        with self._lock:
            session = self._session
            if self._state != "active" or session is None:
                return {"ok": True, "interrupted": False, "active": False, "local_revoked": False, "type7_sent": False, "stale": True, "session_id": session_id, "error": "not_active"}
            if session.session_id != session_id:
                return {"ok": False, "interrupted": False, "local_revoked": False, "type7_sent": False, "stale": True, "error": "stale_session", "session_id": session_id}
            if client_id is not None and session.client_id and client_id != session.client_id:
                return {"ok": False, "interrupted": False, "local_revoked": False, "type7_sent": False, "stale": True, "error": "stale_lease", "session_id": session_id}
            target = str(turn_id or (session.active_ctx.turn_id if session.active_ctx else "__current__"))
            new_epoch, already = self._prepare_interrupt_locked(session, target)
            live_id = session.live_id
        if already:
            result = {
                "ok": True, "interrupted": True, "already_interrupted": True, "local_revoked": True,
                "type7_sent": False, "session_id": session_id, "live_id": live_id,
                "target_turn_id": target, "stale": False, "generation": new_epoch,
            }
            self._log_live({"event": "interrupt_dedup", "session_id": session_id, "live_id": live_id, "target_turn_id": target})
            return result
        sent, err, stale = self._send_type7(session, expected_generation=new_epoch)
        if not sent and not stale:
            # type 7 未发出时允许同目标后续重试，不把未生效的打断伪装成已去重
            with self._lock:
                session.interrupted_turn_ids.discard(target)
        result = {
            "ok": bool(sent), "interrupted": True, "already_interrupted": False, "local_revoked": True,
            "type7_sent": bool(sent), "session_id": session_id, "live_id": live_id,
            "target_turn_id": target, "stale": bool(stale), "generation": new_epoch,
            "error": err or None, "request_id": request_id, "reason": reason,
        }
        self._log_live({
            "event": "interrupt", "session_id": session_id, "live_id": live_id, "target_turn_id": target,
            "local_revoked": True, "type7_sent": bool(sent), "error": err or None, "reason": reason,
            "request_id": request_id,
        })
        return result

    def abandon_unconfirmed_creation(self) -> dict:
        """仅当 pending 没有 live_id 且当前无活跃会话时，允许人工放弃这次未确认创建。

        用于 create_session 网络超时等拿不到 live_id 的情况；有 live_id 时必须走 verify/stop。
        """
        with self._lock:
            if self._state in ("active", "starting", "stopping") or self._session is not None:
                raise LiveError("当前有进行中的 Vidu 会话/启动，不能放弃未确认创建", "busy", 409)
            p = dict(self._pending) if self._pending else None
            if not p:
                data = self._snapshot_locked(private=True)
                data.update({"ok": True, "already_clean": True})
                return data
            if p.get("live_id"):
                raise LiveError("该记录已有 live_id，必须先核查原会话/结束状态，不能直接放弃", "has_live_id", 409)
            rid = p.get("request_id")
            try:
                self._pending_path.unlink(missing_ok=True)
            except OSError as e:
                raise LiveError(f"清除 pending 文件失败: {type(e).__name__}: {e}", "persist_failed", 500)
            # 删除本地未知记录没有取得供应商的结束凭证。
            self._pending = None
            self._live_id = None
            self._state = "idle"
            self._last_status = "idle"
            self._verify_required = False
            self._last_billing = {}
            self._last_error = ""
            self._log_live({"event": "abandon_unconfirmed_creation", "request_id": rid, "client_id": (p.get("client_id") or "")[:32], "last_error": p.get("last_error")})
            data = self._snapshot_locked(private=True)
            data.update({"ok": True, "abandoned": True, "request_id": rid})
            return data

    def playback_state(self, *, session_id: str | None = None, client_id: str | None = None) -> dict:
        """给前端提供后端真实播放状态，用于立即识别本轮语音是否已发送完，不依赖估算时长。"""
        with self._lock:
            session = self._session
            if self._state != "active" or session is None:
                return {"ok": True, "active": False, "session_id": None, "current": None, "last": None}
            if session_id and session.session_id != session_id:
                return {"ok": True, "active": False, "session_id": session.session_id, "current": None, "last": None, "stale": True}
            if client_id and session.client_id and session.client_id != client_id:
                return {"ok": True, "active": False, "session_id": session.session_id, "current": None, "last": None, "stale": True}
            p = session.playback
            current = None
            if isinstance(p, dict):
                current = {
                    "turn_id": p.get("turn_id"), "status": p.get("status"),
                    "sent_bytes": p.get("sent_bytes", 0), "total_bytes": p.get("total_bytes", 0),
                    "streaming_tts": bool(p.get("streaming_tts")),
                }
            last = None
            if isinstance(getattr(session, "last_playback", None), dict):
                lp = session.last_playback
                last = {k: lp.get(k) for k in ("turn_id", "status", "sent_bytes", "total_bytes", "sent_ms", "ended_mono", "error")}
            return {"ok": True, "active": True, "session_id": session.session_id, "current": current, "last": last}

    def verify_last(self) -> dict:
        """对未结记录按原 live_id 查询；只有有效 HTTP 200 + live.status==ended 才解除锁定。"""
        with self._lock:
            if self._state == "active" and self._session is not None:
                data = self._snapshot_locked(private=True, include_rtc=True)
                data.update({"verify_required": False, "already_active": True})
                return data
            if self._state == "stopping":
                data = self._snapshot_locked(private=True)
                data.update({"query_ok": False, "error": "session_is_stopping", "live_id_checked": self._live_id})
                return data
            p = dict(self._pending) if self._pending else None
            live_id = p.get("live_id") if p else None
            if not p:
                data = self._snapshot_locked(private=True)
                data.update({"query_ok": True, "verify_required": False, "live_id_checked": None, "http_status": 0})
                return data
            if self._is_valid_ended_pending(p):
                data = self._snapshot_locked(private=True)
                data.update({"query_ok": True, "live_id_checked": live_id, "http_status": 200})
                return data
            if not live_id:
                data = self._snapshot_locked(private=True)
                data.update({"ok": True, "verify_required": True, "query_ok": False, "live_id_checked": None, "http_status": 0, "error": "missing_live_id_cannot_verify"})
                return data
            request_id = p.get("request_id")
        q = self._query_remote(live_id, timeout_s=self._verify_timeout_s)
        with self._lock:
            p = self._pending
            same = bool(p and p.get("live_id") == live_id and p.get("request_id") == request_id)
            if not same:
                data = self._snapshot_locked(private=True)
                data.update({"query_ok": False, "live_id_checked": live_id, "http_status": q.get("http"), "error": q.get("error") or "pending_changed"})
                return data
            if q["valid"]:
                status = q["status"]
                live = q.get("live") or {}
                p["invalid_record"] = False
                self._last_status = status
                self._last_billing = {k: live.get(k) for k in ("billed_seconds", "credits_cost", "close_reason")}
                if status == "ended":
                    p["phase"] = "ended"
                    p["status"] = "ended"
                    p["verify_required"] = False
                    p["invalid_record"] = False
                    p["live_id"] = live_id
                    if not (isinstance(p.get("request_id"), str) and p.get("request_id").strip()):
                        p["request_id"] = f"verified-{live_id}"
                    for k in ("billed_seconds", "credits_cost", "close_reason"):
                        p[k] = live.get(k)
                    self._verify_required = False
                    if self._state != "active":
                        self._state = "ended"
                    self._last_error = ""
                else:
                    p["phase"] = "pending"
                    p["status"] = status
                    p["verify_required"] = True
                    self._verify_required = True
                    if self._state not in ("active",):
                        self._state = "pending"
                self._persist_pending_locked()
                self._log_live({"event": "verify_last", "live_id": live_id, "status": status, "verify_required": self._verify_required})
            else:
                self._verify_required = True
                if self._state not in ("active", "starting"):
                    self._state = "pending"
                self._log_live({"event": "verify_last_error", "live_id": live_id, "http": q.get("http"), "error": q.get("error")})
            data = self._snapshot_locked(private=True)
            data.update({
                "query_ok": bool(q["valid"]), "live_id_checked": live_id,
                "http_status": q.get("http"), "error": q.get("error") or None,
                "verify_required": self._verify_required,
            })
            return data

    # ---------- WS 发送（锁序：可先拿 send_lock 再拿 engine._lock，绝不反过来等 send_lock） ----------
    def _session_send_lock(self, session: _Session):
        return session.send_lock

    def _send_session_json(self, session: _Session, builder, *, expected_generation: int | None = None) -> tuple[bool, str, bool]:
        """在锁内校验会话+代际后发送；失败返回 (sent, error, stale)。"""
        with self._lock:
            if self._session is not session or self._state != "active":
                return False, "stale_session", True
            if expected_generation is not None and session.epoch != expected_generation:
                return False, "stale_generation", True
            ws = session.ws
            conn_id = session.conn_id
            live_id = session.live_id
            if ws is None or session.closed:
                return False, "ws_closed", False
        lock = self._session_send_lock(session)
        if not lock.acquire(timeout=0.5):
            return False, "send_lock_timeout", False
        try:
            with self._lock:
                if self._session is not session or self._state != "active":
                    return False, "stale_session", True
                if expected_generation is not None and session.epoch != expected_generation:
                    return False, "stale_generation", True
                if ws is None or session.ws is not ws or session.closed:
                    return False, "ws_closed", False
                seq = session.seq
                session.seq += 1
            msg = builder(live_id, conn_id, seq)
            try:
                ws.send(json.dumps(msg, ensure_ascii=False))
            except Exception as e:  # noqa: BLE001
                return False, f"{type(e).__name__}: {e}", False
            return True, "", False
        finally:
            try:
                lock.release()
            except RuntimeError:
                pass

    def _send_type7(self, session: _Session, *, expected_generation: int) -> tuple[bool, str, bool]:
        return self._send_session_json(
            session,
            lambda live_id, conn_id, seq: {"type": 7, "live_id": live_id, "conn_id": conn_id, "seq_id": seq, "payload": {}},
            expected_generation=expected_generation,
        )

    def _send_session_binary(self, ctx: _TurnContext, data: bytes) -> bool:
        session = ctx.session
        with self._lock:
            if not self._ctx_valid_locked(ctx):
                return False
            ws = session.ws
            if ws is None or session.closed:
                return False
        if not session.send_lock.acquire(timeout=0.5):
            return False
        try:
            with self._lock:
                if not self._ctx_valid_locked(ctx):
                    return False
                if session.ws is not ws or ws is None or session.closed:
                    return False
            ws.send_binary(data)
            return True
        except Exception as e:  # noqa: BLE001
            session.ws_events.append({"t": round(self._clock() - session.started_mono, 2), "send_error": f"{type(e).__name__}: {e}"})
            return False
        finally:
            try:
                session.send_lock.release()
            except RuntimeError:
                pass

    def _ctx_valid_locked(self, ctx: _TurnContext) -> bool:
        session = ctx.session
        return bool(
            self._state == "active" and self._session is session and session is not None
            and session.epoch == ctx.generation and session.accepting and not session.closed
            and not session.cancel.is_set() and not ctx.cancel.is_set()
        )

    def _ctx_valid(self, ctx: _TurnContext) -> bool:
        with self._lock:
            return self._ctx_valid_locked(ctx)

    def _canceled_result(self, ctx: _TurnContext) -> dict:
        return {
            "ok": False, "interrupted": True, "error": "interrupted", "status": "canceled",
            "session_id": ctx.session.session_id, "turn_id": ctx.turn_id,
            "request_id": ctx.request_id, "generation": ctx.generation,
        }

    def _resolve_ctx_locked(self, session: _Session, ctx: _TurnContext, reason: str = "canceled", waiter: concurrent.futures.Future | None = None) -> None:
        ctx.cancel.set()
        res = self._canceled_result(ctx)
        res["cancel_reason"] = reason
        session.req_results[ctx.request_id] = res
        if len(session.req_results) > 256:
            try:
                session.req_results.pop(next(iter(session.req_results)))
            except Exception:
                pass
        w = waiter or ctx.waiter
        if w is not None and not w.done():
            try:
                w.set_result(res)
            except Exception:
                pass

    def _cancel_session_turns_locked(self, session: _Session, reason: str) -> None:
        session.accepting = False
        session.cancel.set()
        session.epoch += 1
        if session.active_ctx is not None:
            self._resolve_ctx_locked(session, session.active_ctx, reason)
            session.active_ctx.cancel.set()
        for ctx, waiter in list(session.pending_turns):
            ctx.cancel.set()
            self._resolve_ctx_locked(session, ctx, reason, waiter=waiter)
        session.pending_turns.clear()
        if session.playback is not None:
            session.playback["cancel"].set()
        session.active_ctx = None
        session.active_turn_id = None

    # ---------- 启动/创建/连接 ----------
    def _reconcile_pending_for_start(self) -> dict:
        with self._lock:
            p = dict(self._pending) if self._pending else None
            if not p:
                return {"resolved": True, "reason": "no_pending"}
            if p.get("invalid_record"):
                # 损坏/语义无效记录不能靠 start 自动对账放行；必须显式 verify 原 live_id 得到 ended
                return {"resolved": False, "error": "invalid_pending_requires_explicit_verify"}
            if self._is_valid_ended_pending(p):
                return {"resolved": True, "reason": "already_ended"}
            live_id = p.get("live_id")
            request_id = p.get("request_id")
            if not live_id:
                return {"resolved": False, "error": "missing_live_id"}
        q = self._query_remote(live_id, timeout_s=self._verify_timeout_s)
        if q["valid"] and q["status"] == "ended":
            with self._lock:
                p = self._pending
                if p and p.get("live_id") == live_id and p.get("request_id") == request_id:
                    live = q.get("live") or {}
                    p["phase"] = "ended"
                    p["status"] = "ended"
                    p["verify_required"] = False
                    p["live_id"] = live_id
                    if not (isinstance(p.get("request_id"), str) and p.get("request_id").strip()):
                        p["request_id"] = f"verified-{live_id}"
                    for k in ("billed_seconds", "credits_cost", "close_reason"):
                        p[k] = live.get(k)
                    self._last_status = "ended"
                    self._last_billing = {k: live.get(k) for k in ("billed_seconds", "credits_cost", "close_reason")}
                    self._verify_required = False
                    if self._state != "active":
                        self._state = "ended"
                    self._persist_pending_locked()
                    return {"resolved": True, "reason": "query_ended"}
            return {"resolved": False, "error": "pending_changed"}
        if q["valid"] and q["status"] != "ended":
            # 只有同一 ID 的有效查询明确返回 ended 才放行；非 ended 必须由操作者显式 stop/verify 清理，不盲目挂断后另开新场
            return {"resolved": False, "error": f"non_ended_status_{q.get('status')}"}
        return {"resolved": False, "error": q.get("error") or "query_failed"}

    def avatar_info(self) -> dict:
        with self._lock:
            path = self._image_file
            is_default = False
            try:
                is_default = path.resolve() == IMAGE_FILE.resolve()
            except OSError:
                pass
            try:
                st = path.stat()
                size = st.st_size
                mtime = st.st_mtime
            except OSError:
                size = 0
                mtime = 0
            return {
                "ok": True,
                "name": "默认形象" if is_default else self._avatar_name,
                "is_default": is_default,
                "size_bytes": size,
                "updated_at": mtime,
                "source": "default" if is_default else "uploaded",
                "active_session": self._state == "active",
                "note": "仅下一场连接生效；当前已连接会话不会热替换",
            }

    def avatar_path(self) -> Path:
        with self._lock:
            return Path(self._image_file)

    def save_avatar_upload(self, data: bytes, content_type: str = "", name: str = "") -> dict:
        if not isinstance(data, (bytes, bytearray)) or not data:
            raise LiveError("空图片文件", "invalid_avatar", 400)
        if len(data) > AVATAR_MAX_BYTES:
            raise LiveError(f"人物图片过大（{len(data)} > {AVATAR_MAX_BYTES} bytes）", "avatar_too_large", 413)
        ext, mime = _avatar_ext(bytes(data))
        with self._lock:
            avatar_dir = self._cache_root / "avatars"
            avatar_dir.mkdir(parents=True, exist_ok=True)
            target = avatar_dir / f"avatar-{uuid.uuid4().hex[:12]}{ext}"
            target.write_bytes(bytes(data))
            try:
                target.chmod(0o600)
            except OSError:
                pass
            old = self._image_file
            self._image_file = target
            self._avatar_name = (str(name or "").strip() or target.name)[:120]
            try:
                self._avatar_meta_path.write_text(json.dumps({
                    "path": str(target), "name": self._avatar_name, "mime": mime,
                    "updated_at": time.time(),
                }, ensure_ascii=False, indent=2), encoding="utf-8")
            except OSError:
                pass
            # 清理上一张由本地上传的旧图（默认素材不删）
            try:
                if old and old.resolve().parent == avatar_dir.resolve() and old.resolve() != target.resolve():
                    old.unlink(missing_ok=True)
            except OSError:
                pass
            self._log_live({"event": "avatar_changed", "source": "upload", "name": self._avatar_name, "bytes": len(data), "active_session": self._state == "active"})
            return self.avatar_info()

    def reset_avatar(self) -> dict:
        with self._lock:
            old = self._image_file
            self._image_file = IMAGE_FILE
            self._avatar_name = IMAGE_FILE.name
            try:
                self._avatar_meta_path.unlink(missing_ok=True)
            except OSError:
                pass
            try:
                avatar_dir = self._cache_root / "avatars"
                if old and old.resolve().parent == avatar_dir.resolve():
                    old.unlink(missing_ok=True)
            except OSError:
                pass
            self._log_live({"event": "avatar_changed", "source": "reset", "active_session": self._state == "active"})
            return self.avatar_info()

    def control_action(self, text: str, *, session_id: str | None = None, client_id: str | None = None) -> dict:
        clean = str(text or "").strip()[:200]
        if not clean:
            raise LiveError("动作文本不能为空", "invalid_action_text", 400)
        with self._lock:
            session = self._session
            if self._state != "active" or session is None:
                raise LiveError("Vidu session is not active", "not_active", 409)
            if session_id and session.session_id != session_id:
                raise LiveError("stale session", "stale_session", 409)
            if client_id and session.client_id and session.client_id != client_id:
                raise LiveError("stale lease", "stale_lease", 409)
        sent, err, stale = self._send_session_json(
            session,
            lambda live_id, conn_id, seq: {
                "type": 9, "live_id": live_id, "conn_id": conn_id, "seq_id": seq,
                "payload": {"text_msg": {"msg_id": f"ctrl-action-{uuid.uuid4().hex[:12]}", "content": clean, "timestamp": int(time.time() * 1000)}},
            },
        )
        if not sent:
            raise LiveError(f"发送动作失败：{err}", "stale_session" if stale else "send_failed", 409 if stale else 502)
        self._log_live({"event": "vidu_control_action", "session_id": session.session_id, "live_id": session.live_id, "action": clean})
        return {"ok": True, "sent": True, "action_text": clean, "session_id": session.session_id}

    def control_baseline_reset(self, *, session_id: str | None = None, client_id: str | None = None) -> dict:
        """发送 Vidu baseline_reset（type=15）：把人物姿态复位到不说话的初始画面。"""
        with self._lock:
            session = self._session
            if self._state != "active" or session is None:
                raise LiveError("Vidu session is not active", "not_active", 409)
            if session_id and session.session_id != session_id:
                raise LiveError("stale session", "stale_session", 409)
            if client_id and session.client_id and session.client_id != client_id:
                raise LiveError("stale lease", "stale_lease", 409)
        sent, err, stale = self._send_session_json(
            session,
            lambda live_id, conn_id, seq: {"type": 15, "live_id": live_id, "conn_id": conn_id, "seq_id": seq, "payload": {}},
        )
        if not sent:
            raise LiveError(f"发送画面复位失败：{err}", "stale_session" if stale else "send_failed", 409 if stale else 502)
        self._log_live({"event": "vidu_control_reset", "session_id": session.session_id, "live_id": session.live_id})
        return {"ok": True, "sent": True, "session_id": session.session_id, "note": "baseline_reset(type=15) 已发送；异步结果见 type=104（source=baseline_reset）。不要高频重复触发。"}

    def control_background(self, data: bytes, content_type: str = "", name: str = "", *, session_id: str | None = None, client_id: str | None = None, kind: str = "background") -> dict:
        if kind not in ("background", "object", "garment"):
            raise LiveError("参考图 kind 必须是 background/object/garment", "invalid_reference_kind", 400)
        if not data:
            raise LiveError("空背景参考图", "invalid_background", 400)
        if len(data) > 8 * 1024 * 1024:
            raise LiveError("背景参考图过大（上限 8MB）", "background_too_large", 413)
        ext, mime = _avatar_ext(bytes(data))
        import base64 as _base64
        with self._lock:
            session = self._session
            if self._state != "active" or session is None:
                raise LiveError("Vidu session is not active", "not_active", 409)
            if session_id and session.session_id != session_id:
                raise LiveError("stale session", "stale_session", 409)
            if client_id and session.client_id and session.client_id != client_id:
                raise LiveError("stale lease", "stale_lease", 409)
        image_id = f"bg-{uuid.uuid4().hex[:12]}"
        uri = f"data:{mime};base64,{_base64.b64encode(bytes(data)).decode('ascii')}"
        sent, err, stale = self._send_session_json(
            session,
            lambda live_id, conn_id, seq: {
                "type": 11, "live_id": live_id, "conn_id": conn_id, "seq_id": seq,
                "payload": {"prompt_operation": {"op_type": "switch", "images": [{
                    "image_uri": uri, "image_id": image_id, "kind": kind,
                    "user_text": str(name or ("参考图-" + kind))[:120],
                }]}},
            },
        )
        if not sent:
            raise LiveError(f"发送背景切换失败：{err}", "stale_session" if stale else "send_failed", 409 if stale else 502)
        self._log_live({"event": "vidu_control_background", "session_id": session.session_id, "live_id": session.live_id, "image_id": image_id, "kind": kind, "bytes": len(data), "mime": mime})
        return {"ok": True, "sent": True, "image_id": image_id, "kind": kind, "mime": mime, "bytes": len(data), "session_id": session.session_id, "note": "参考图切换为异步执行，Vidu 会回 type=12 ack 与 type=104 最终结果"}

    def control_remove_reference(self, *, session_id: str | None = None, client_id: str | None = None) -> dict:
        with self._lock:
            session = self._session
            if self._state != "active" or session is None:
                raise LiveError("Vidu session is not active", "not_active", 409)
            if session_id and session.session_id != session_id:
                raise LiveError("stale session", "stale_session", 409)
            if client_id and session.client_id and session.client_id != client_id:
                raise LiveError("stale lease", "stale_lease", 409)
        sent, err, stale = self._send_session_json(
            session,
            lambda live_id, conn_id, seq: {
                "type": 11, "live_id": live_id, "conn_id": conn_id, "seq_id": seq,
                "payload": {"prompt_operation": {"op_type": "remove"}},
            },
        )
        if not sent:
            raise LiveError(f"清除参考图失败：{err}", "stale_session" if stale else "send_failed", 409 if stale else 502)
        self._log_live({"event": "vidu_control_remove_reference", "session_id": session.session_id, "live_id": session.live_id})
        return {"ok": True, "sent": True, "session_id": session.session_id, "note": "已发送 remove 参考图指令（异步结果以 Vidu type=12/104 为准）"}

    def _service_key_files(self) -> dict[str, Path]:
        return {
            "vidu": VIDU_KEY,
            "deepseek": self._deepseek_key,
            "dashscope": self._tts_key,
            "volc": VOICE_MANAGER.volc_key_file,
        }

    @staticmethod
    def _key_configured(path: Path) -> bool:
        try:
            return bool(path.read_text(encoding="utf-8").strip())
        except (OSError, UnicodeError):
            return False

    def service_settings(self) -> dict:
        with self._lock:
            keys = {name: self._key_configured(path) for name, path in self._service_key_files().items()}
            volc_from_env = bool(os.environ.get("VOLC_TTS_API_KEY", "").strip())
            keys["volc"] = keys["volc"] or volc_from_env
            return {
                "ok": True,
                "keys": keys,
                "volc_from_env": volc_from_env,
                "tts_provider": VOICE_MANAGER.active_provider(),
                "editable": self._state not in ("starting", "active", "stopping") and self._session is None,
                "ffmpeg": bool(shutil.which("ffmpeg")),
                "ffprobe": bool(shutil.which("ffprobe")),
            }

    def save_service_key(self, service: object, value: object) -> dict:
        files = self._service_key_files()
        if not isinstance(service, str) or service not in files:
            raise LiveError("未知的服务", "invalid_service", 400)
        key = value.strip() if isinstance(value, str) else ""
        if service == "vidu" and key.startswith("Token "):
            key = key.removeprefix("Token ").strip()
        if not 8 <= len(key) <= 1024 or any(not 33 <= ord(char) <= 126 for char in key):
            raise LiveError("请填写有效的 API Key，每次粘贴一行", "invalid_key", 400)
        with self._lock:
            if self._state in ("starting", "active", "stopping") or self._session is not None:
                raise LiveError("请先结束当前会话再更换密钥", "busy", 409)
            if service == "volc" and os.environ.get("VOLC_TTS_API_KEY", "").strip():
                raise LiveError("豆包正在使用 VOLC_TTS_API_KEY 环境变量，请在启动环境中更新", "environment_key", 409)
            path = files[service]
            temp_path = None
            try:
                path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
                with tempfile.NamedTemporaryFile(
                    mode="w", encoding="utf-8", dir=path.parent, prefix=".service-key-", delete=False,
                ) as temp:
                    temp_path = Path(temp.name)
                    temp.write(key + "\n")
                os.replace(temp_path, path)
            except OSError:
                raise LiveError("本机密钥文件保存失败，请检查目录权限", "key_write_failed", 500) from None
            finally:
                if temp_path is not None:
                    try:
                        temp_path.unlink(missing_ok=True)
                    except OSError:
                        pass
            return self.service_settings()

    def _preflight(self) -> None:
        """在创建意图落盘前拦截本地配置缺失，不访问第三方。"""
        if self._create_fn is not _default_create:
            return
        missing = []

        if not self._key_configured(VIDU_KEY):
            missing.append("Vidu 密钥")
        if not self._key_configured(self._deepseek_key):
            missing.append("DeepSeek 密钥")
        if VOICE_MANAGER.active_provider() == "volcengine":
            if not os.environ.get("VOLC_TTS_API_KEY", "").strip() and not self._key_configured(VOICE_MANAGER.volc_key_file):
                missing.append("豆包 TTS 密钥")
            if not self._key_configured(self._voice_file):
                missing.append("豆包音色")
        elif not self._key_configured(self._tts_key):
            missing.append("Qwen TTS 密钥")
        if not shutil.which("ffmpeg"):
            missing.append("FFmpeg")
        try:
            with self._image_file.open("rb") as f:
                _avatar_ext(f.read(12))
        except (OSError, LiveError):
            missing.append("有效人物形象（后台管理 → 人物形象）")
        if missing:
            raise LiveError("本地配置不全，未创建会话。请检查 " + "、".join(missing), "preflight", 400)

    def start(self, request_id: str | None = None, client_id: str | None = None, gesture_profile: str | None = None, show_config: dict | None = None) -> dict:
        request_id = str(request_id) if request_id else uuid.uuid4().hex
        client_id = str(client_id) if client_id else ""
        profile_id = normalize_profile(gesture_profile)
        idle_cfg = idle_motion_for(profile_id) or IDLE_MOTION
        show_config_safe = _sanitize_show_config(show_config)
        # 1) 检查状态/重复 request_id/未结记录
        with self._lock:
            if self._state == "starting":
                if self._pending and self._pending.get("request_id") == request_id:
                    raise LiveError("该 request_id 的开场请求仍在进行中", "start_in_progress", 409, {"request_id": request_id})
                raise LiveError("已有开场/连接流程进行中", "busy", 409, self._public_snapshot_locked())
            if self._state == "stopping":
                raise LiveError("会话正在停止/核对中，暂不能开新场", "stopping", 409, self._public_snapshot_locked())
            if self._state == "active" and self._session is not None:
                if self._session.request_id == request_id:
                    data = self._snapshot_locked(private=True, include_rtc=True)
                    data["idempotent"] = True
                    return data
                raise LiveError("Vidu session already active", "active", 409, {"active": True, "session_id": self._session.session_id, "live_id": self._session.live_id})
            if self._pending and self._pending.get("request_id") == request_id and self._is_valid_ended_pending(self._pending):
                raise LiveError("该 request_id 已结束，如需新场请使用新的 request_id", "duplicate_request_id", 409, self._public_snapshot_locked())
            reconcile = bool(self._pending_blocker_locked())
        if reconcile:
            rec = self._reconcile_pending_for_start()
            with self._lock:
                if self._pending_blocker_locked():
                    raise LiveError(
                        "上一场 Vidu 会话结束状态尚未确认，已锁定新会话；请先核查原 live_id（verify）",
                        "verify_required", 409,
                        {**self._public_snapshot_locked(), "reconcile": rec},
                    )
        # 2) 调用创建前先持久化开场意图
        with self._lock:
            if self._state not in ("idle", "ended", "pending"):
                raise LiveError("当前状态不能开场", "busy", 409, self._public_snapshot_locked())
            if self._pending_blocker_locked():
                raise LiveError("上一场 Vidu 会话尚未确认 ended", "verify_required", 409, self._public_snapshot_locked())
            self._preflight()
            old_state, old_pending, old_live_id, old_status, old_billing, old_verify = (
                self._state, self._pending, self._live_id, self._last_status, self._last_billing, self._verify_required,
            )
            safe_request_id = request_id[:128]
            pending_baseline = self._session_fingerprint()
            self._pending = self._new_pending(safe_request_id, client_id[:128], "intent", status="creating", verify_required=True)
            self._pending["session_before"] = pending_baseline
            self._state = "starting"
            self._verify_required = False
            self._last_billing = {}
            self._last_status = "creating"
            self._last_error = ""
            self._cancel_start_event = threading.Event()
            self._start_done_event = threading.Event()
            self._last_start_request_id = safe_request_id
            try:
                self._persist_pending_locked(raise_error=True)
            except Exception:
                self._state, self._pending, self._live_id, self._last_status, self._last_billing, self._verify_required = (
                    old_state, old_pending, old_live_id, old_status, old_billing, old_verify,
                )
                raise
            self._live_id = None
            self._log_live({"event": "start_intent", "request_id": safe_request_id, "client_id": client_id[:32]})

        # 3) 网络创建（锁外）；仅当 session 文件相对 intent 前基线有可靠变化时才归因本次创建
        create_error: BaseException | None = None
        raw: dict = {}
        try:
            self._create_fn(self._image_file, self._session_path, self._record_dir / "live_session_redacted.json", "720p", False, idle_motion=idle_cfg)
            if self._session_changed_since(pending_baseline):
                raw = self._read_session_raw()
        except BaseException as e:  # noqa: BLE001
            create_error = e
            # 只有本次调用期间新写出的 session 文件才可作为线索，绝不误用旧场文件
            try:
                if self._session_changed_since(pending_baseline):
                    raw = self._read_session_raw()
            except Exception:
                raw = {}
        live = raw.get("live") if isinstance(raw, dict) else {}
        live_id = live.get("id") if isinstance(live, dict) and isinstance(live.get("id"), str) and live.get("id") else None
        secret = raw.get("client_secret") if isinstance(raw, dict) and isinstance(raw.get("client_secret"), str) else None
        rtc = raw.get("managed_rtc") if isinstance(raw, dict) and isinstance(raw.get("managed_rtc"), dict) else None

        # 4) 拿到 live_id 立即关联并原子保存
        with self._lock:
            if live_id:
                self._pending["live_id"] = live_id
                self._pending["phase"] = "created"
                self._live_id = live_id
                self._persist_pending_locked()
            cancel_requested = bool(self._cancel_start_event.is_set() or (self._pending or {}).get("cancel_requested"))

        def _abort_created(code: str, message: str, http_status: int = 502, send_hangup: bool = True) -> None:
            res = {}
            if live_id:
                res = self._pending_cleanup(live_id, request_id, secret, send_hangup=bool(send_hangup and secret), reason=code, wait_timeout=self._stop_wait_s)
            else:
                with self._lock:
                    if self._pending and self._pending.get("request_id") == request_id:
                        self._pending["phase"] = "unknown"
                        self._pending["status"] = "unknown"
                        self._pending["verify_required"] = True
                        self._pending["last_error"] = _scrub_text(message)
                        self._persist_pending_locked()
                        self._verify_required = True
                        self._state = "pending"
                        self._last_status = "unknown"
                        self._last_error = _scrub_text(message)
                res = {**self._snapshot_locked(private=False), "ok": True, "active": False, "ended": False, "verify_required": True, "status": "unknown", "live_id": None}
            self._start_done_event.set()
            raise LiveError(message, code, http_status, res)

        if cancel_requested and live_id:
            self._log_live({"event": "start_cancelled_late", "request_id": request_id, "live_id": live_id})
            _abort_created("start_cancelled", "开场已被取消；迟到的创建结果已交同一清理流程处理", 409, True)
        if create_error is not None:
            msg = f"Vidu session creation failed: {type(create_error).__name__}: {create_error}"
            self._log_live({"event": "create_error", "request_id": request_id, "live_id": live_id, "error": msg})
            _abort_created("create_failed", msg, 502, True)
        if not live_id or not secret:
            missing = "live.id" if not live_id else "client_secret"
            self._log_live({"event": "create_incomplete", "request_id": request_id, "live_id": live_id, "missing": missing})
            if live_id and not secret:
                # 无 secret 无法发送挂断；只查询/待核查，不新开
                res = {**self.snapshot(private=False), "ok": True, "active": False, "ended": False, "verify_required": True, "status": "unknown", "live_id": live_id}
                with self._lock:
                    if self._pending and self._pending.get("request_id") == request_id:
                        self._pending["phase"] = "unknown"
                        self._pending["status"] = "unknown"
                        self._pending["verify_required"] = True
                        self._pending["last_error"] = f"missing {missing}"
                        self._persist_pending_locked()
                        self._verify_required = True
                        self._state = "pending"
                        self._last_status = "unknown"
                self._start_done_event.set()
                raise LiveError(f"创建响应缺少 {missing}，已保留身份待核查", "create_incomplete", 502, res)
            _abort_created("create_incomplete", f"创建响应缺少 {missing}，已清理并待核查", 502, True)

        missing_rtc = []
        if rtc is None:
            missing_rtc.append("managed_rtc")
        else:
            if not rtc.get("token"):
                missing_rtc.append("managed_rtc.token")
            if not rtc.get("user_id"):
                missing_rtc.append("managed_rtc.user_id")
            if not (rtc.get("channel_id") or rtc.get("app_id")):
                missing_rtc.append("managed_rtc.channel_id")
        if missing_rtc:
            self._log_live({"event": "create_missing_rtc", "request_id": request_id, "live_id": live_id, "missing": missing_rtc})
            _abort_created("create_missing_rtc", f"创建响应缺少 RTC 凭证：{', '.join(missing_rtc)}；已清理并待核查", 502, True)

        # 5) 连接 WS + 握手（检查 ACK.success；失败不启动接收线程/看门狗）
        ws = None
        conn_id = f"app-conn-{uuid.uuid4().hex[:12]}"
        try:
            qs = urllib.parse.urlencode({"conn_id": conn_id, "client_secret": secret})
            url = f"wss://api.vidu.cn/live/v1/external-lives/{live_id}/stream?{qs}"
            ws = self._ws_connect_fn(url, timeout=10)
            if self._cancel_start_event.is_set():
                raise LiveError("开场已被取消", "start_cancelled", 409, {})
            ws.settimeout(1.0)
            ws.send(json.dumps({
                "type": 1, "live_id": live_id, "conn_id": conn_id, "seq_id": 1,
                "payload": {"conn_init": {"version": 1}},
            }, ensure_ascii=False))
            ack = None
            deadline = time.monotonic() + min(self._ack_timeout_s, 20.0)
            while time.monotonic() < deadline:
                if self._cancel_start_event.is_set():
                    raise LiveError("开场已被取消", "start_cancelled", 409, {})
                try:
                    raw_msg = ws.recv()
                except Exception as e:  # noqa: BLE001
                    if type(e).__name__ == "WebSocketTimeoutException":
                        continue
                    raise
                if isinstance(raw_msg, bytes):
                    continue
                try:
                    msg = json.loads(raw_msg)
                except Exception:
                    continue
                if isinstance(msg, dict) and msg.get("type") == 2:
                    ack = msg
                    break
            ok_ack = bool(
                ack and isinstance(ack.get("payload"), dict)
                and isinstance(ack["payload"].get("conn_init_ack"), dict)
                and ack["payload"]["conn_init_ack"].get("success") is True
            )
            if not ok_ack:
                raise RuntimeError("Vidu conn_init_ack failed or missing success=true")
            started_mono = self._clock()
            started_wall = time.time()
            session_id = uuid.uuid4().hex[:12]
            session = _Session(
                session_id=session_id, request_id=request_id, client_id=client_id,
                live_id=live_id, conn_id=conn_id, client_secret=secret, managed_rtc=rtc,
                ws=ws, started_mono=started_mono, started_wall=started_wall,
            )
            session.gesture_profile = profile_id
            session.gesture_last = {}
            session.show_config = show_config_safe
            try:
                voice_info = {"provider": VOICE_MANAGER.active_provider(), "voice_id": VOICE_MANAGER.current_voice_id()}
            except Exception:
                voice_info = {}
            self._archive_data[session_id] = {
                "show_config": show_config_safe,
                "gesture_profile": profile_id,
                "idle_motion": idle_cfg.get("source"),
                "voice": voice_info,
                "avatar": getattr(self, "_avatar_name", None),
            }
            with self._lock:
                if self._cancel_start_event.is_set() or self._state != "starting":
                    raise LiveError("开场已被取消", "start_cancelled", 409, {})
                if not self._pending or self._pending.get("request_id") != request_id or self._pending.get("live_id") != live_id:
                    raise LiveError("开场意图已被其他请求替换", "stale_start", 409, {})
                self._session = session
                self._state = "active"
                self._verify_required = False
                self._last_status = "on_live"
                self._last_billing = {}
                self._last_error = ""
                self._pending["session_id"] = session_id
                self._pending["phase"] = "active"
                self._pending["status"] = "on_live"
                self._pending["verify_required"] = False
                self._persist_pending_locked()
                session.last_heartbeat = self._clock()
                session.recv_thread = threading.Thread(target=self._recv_loop, args=(session,), name=f"vidu-recv-{session_id[:6]}", daemon=True)
                session.watchdog_thread = threading.Thread(target=self._watchdog_loop, args=(session,), name=f"vidu-wd-{session_id[:6]}", daemon=True)
                session.recv_thread.start()
                session.watchdog_thread.start()
            self._log_live({
                "event": "session_start", "session_id": session_id, "live_id": live_id,
                "request_id": request_id, "generation": session.epoch,
                "rtc": {k: rtc.get(k) for k in ("provider", "channel_id", "user_id")},
                "idle_motion": idle_cfg.get("source"),
                "gesture_profile": profile_id,
            })
            self._start_done_event.set()
            data = self.snapshot(private=True, include_rtc=True)
            data["idempotent"] = False
            return data
        except LiveError as e:
            if ws is not None:
                try:
                    ws.close()
                except Exception:
                    pass
            self._log_live({"event": "start_failed", "request_id": request_id, "live_id": live_id, "code": e.code, "error": str(e)})
            # 清理归属明确的已创建会话；只处理捕获的 live_id
            res = self._pending_cleanup(live_id, request_id, secret, send_hangup=bool(secret), reason=e.code, wait_timeout=self._stop_wait_s)
            if not e.extra:
                e.extra = res
                e.extra["cancelled"] = e.code == "start_cancelled"
            self._start_done_event.set()
            raise
        except Exception as e:  # noqa: BLE001
            if ws is not None:
                try:
                    ws.close()
                except Exception:
                    pass
            msg = f"Vidu connect/ACK failed: {type(e).__name__}: {e}"
            self._log_live({"event": "connect_error", "request_id": request_id, "live_id": live_id, "error": msg})
            res = self._pending_cleanup(live_id, request_id, secret, send_hangup=bool(secret), reason="connect_failed", wait_timeout=self._stop_wait_s)
            self._start_done_event.set()
            raise LiveError(msg, "connect_failed", 502, res)

    def _recv_loop(self, session: _Session) -> None:
        while not session.recv_stop.is_set():
            ws = session.ws
            if ws is None:
                break
            try:
                raw = ws.recv()
            except Exception as e:  # noqa: BLE001
                if session.recv_stop.is_set() or type(e).__name__ in ("ConnectionClosedOK", "ConnectionClosed"):
                    break
                if type(e).__name__ == "WebSocketTimeoutException":
                    continue
                err_text = f"{type(e).__name__}: {e}"
                session.ws_events.append({"t": round(self._clock() - session.started_mono, 2), "recv_error": err_text})
                try:
                    session.ws_last_error = err_text
                except Exception:
                    pass
                self._log_live({"event": "ws_recv_error", "session_id": session.session_id, "live_id": session.live_id, "error": err_text})
                self._remote_end(session, "ws_error")
                break
            if isinstance(raw, bytes):
                continue
            try:
                msg = json.loads(raw)
            except Exception:
                continue
            if not isinstance(msg, dict):
                continue
            et = msg.get("type")
            session.ws_events.append({"t": round(self._clock() - session.started_mono, 2), "type": et})
            if et in (12, 104):
                try:
                    summary = json.dumps(msg.get("payload"), ensure_ascii=False)[:1200]
                except Exception:
                    summary = ""
                self._log_live({
                    "event": "vidu_control_ack" if et == 12 else "vidu_control_result",
                    "session_id": session.session_id, "live_id": session.live_id,
                    "type": et, "payload": summary,
                })
            if et == 6:
                self._remote_end(session, "remote_hangup")
                break

    def _watchdog_loop(self, session: _Session) -> None:
        while not session.watchdog_stop.wait(self._watchdog_interval_s):
            reason = ""
            with self._lock:
                if self._session is not session or self._state != "active":
                    return
                now = self._clock()
                elapsed = now - session.started_mono
                if now - session.last_heartbeat > self._heartbeat_timeout_s:
                    reason = "heartbeat_timeout"
                elif self._max_session_s > 0 and elapsed >= self._max_session_s - self._stop_margin_s:
                    reason = "max_duration"
            if reason:
                self._log_live({"event": "watchdog_stop", "session_id": session.session_id, "live_id": session.live_id, "reason": reason, "elapsed_s": round(self._clock() - session.started_mono, 2)})
                self._trigger_async_stop(session, reason)
                return

    def _trigger_async_stop(self, session: _Session, reason: str) -> None:
        with self._lock:
            if self._session is not session or self._state != "active":
                return
            sh, launch = self._begin_active_stop_locked(session, reason, send_hangup=True, use_ws_send=True)
        if launch:
            self._launch_shutdown(sh)

    def _remote_end(self, session: _Session, reason: str) -> None:
        with self._lock:
            if self._session is not session or self._state != "active":
                return
            self._cancel_session_turns_locked(session, reason)
            session.watchdog_stop.set()
            session.recv_stop.set()
            session.accepting = False
            self._state = "stopping"
            if self._pending and self._pending.get("live_id") == session.live_id:
                self._pending["phase"] = "stopping"
                self._pending["session_id"] = session.session_id
                self._persist_pending_locked()
            sh = _Shutdown(
                session=session, session_id=session.session_id, request_id=session.request_id,
                live_id=session.live_id, client_secret=session.client_secret, ws=session.ws,
                conn_id=session.conn_id, send_hangup=(reason != "remote_hangup"), use_ws_send=False, reason=reason,
            )
            self._shutdown = sh
            sh.launched = True
        self._log_live({"event": "remote_hangup" if reason == "remote_hangup" else "ws_failure", "session_id": session.session_id, "live_id": session.live_id, "reason": reason, "error": getattr(session, "ws_last_error", None) if reason == "ws_error" else None})
        t = threading.Thread(target=self._run_shutdown, args=(sh,), name=f"vidu-stop-{session.session_id[:6]}", daemon=True)
        t.start()

    def _begin_active_stop_locked(self, session: _Session, reason: str, *, send_hangup: bool, use_ws_send: bool) -> tuple[_Shutdown, bool]:
        existing = self._shutdown
        if existing is not None and existing.session is session and not existing.done.is_set():
            return existing, False
        self._cancel_session_turns_locked(session, reason)
        session.watchdog_stop.set()
        session.recv_stop.set()
        self._state = "stopping"
        self._verify_required = True
        if self._pending and self._pending.get("live_id") == session.live_id:
            self._pending["phase"] = "stopping"
            self._pending["session_id"] = session.session_id
            self._pending["verify_required"] = True
            self._persist_pending_locked()
        sh = _Shutdown(
            session=session, session_id=session.session_id, request_id=session.request_id,
            live_id=session.live_id, client_secret=session.client_secret, ws=session.ws,
            conn_id=session.conn_id, send_hangup=send_hangup, use_ws_send=use_ws_send, reason=reason,
        )
        self._shutdown = sh
        sh.launched = True
        self._log_live({"event": "stop_begin", "session_id": session.session_id, "live_id": session.live_id, "reason": reason})
        return sh, True

    def _launch_shutdown(self, sh: _Shutdown) -> None:
        with self._lock:
            if sh.launched and getattr(sh, "_thread_started", False):
                return
            sh._thread_started = True  # type: ignore[attr-defined]
        t = threading.Thread(target=self._run_shutdown, args=(sh,), name=f"vidu-stop-{(sh.session_id or 'pending')[:6]}", daemon=True)
        t.start()

    def _run_shutdown(self, sh: _Shutdown) -> None:
        result: dict = {
            "ok": True, "active": False, "ended": False, "status": "unknown",
            "verify_required": True, "billed_seconds": None, "credits_cost": None, "close_reason": None,
            "stop_reason": sh.reason, "session_id": sh.session_id, "request_id": sh.request_id,
            "live_id": sh.live_id, "hangup_sent": False, "error": None,
        }
        try:
            session = sh.session
            if session is not None:
                try:
                    session.executor.shutdown(wait=False, cancel_futures=True)
                except Exception:
                    pass
            hangup_sent = False
            if sh.send_hangup:
                if sh.use_ws_send and session is not None and sh.ws is not None:
                    hangup_sent = self._send_hangup_on_ws(sh, session)
                    if not hangup_sent:
                        # 发送锁被卡住的旧发送占着时，先关旧连接撤销发送，再用归属明确的凭证走新连接发 type5
                        try:
                            sh.ws.close()
                        except Exception:
                            pass
                if not hangup_sent and sh.client_secret and sh.live_id:
                    hangup_sent = self._hangup_via_new_ws(sh)
            result["hangup_sent"] = bool(hangup_sent)
            if sh.ws is not None:
                try:
                    sh.ws.close()
                except Exception:
                    pass
            if session is not None:
                with self._lock:
                    session.closed = True
                    session.ws = None
                for th in (session.recv_thread, session.watchdog_thread):
                    if th is not None and th.is_alive() and th is not threading.current_thread():
                        try:
                            th.join(timeout=0.25)
                        except Exception:
                            pass
            # 查账有独立截止时间；即使供应商查询一直阻塞也不挂住 stop/看门狗
            deadline = time.monotonic() + self._stop_confirm_s
            last_valid: dict = {}
            last_error = ""
            while True:
                remaining = deadline - time.monotonic()
                q = self._query_remote(sh.live_id, timeout_s=min(max(0.05, self._verify_timeout_s), max(0.05, remaining)))
                if q["valid"]:
                    last_valid = q
                    if q["status"] == "ended":
                        break
                    last_error = ""
                else:
                    last_error = q.get("error") or ""
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    break
                self._sleep(min(0.25, max(0.0, remaining)))
            if last_valid:
                live = last_valid.get("live") or {}
                status = last_valid["status"]
                result.update({
                    "status": status, "ended": status == "ended",
                    "billed_seconds": live.get("billed_seconds"),
                    "credits_cost": live.get("credits_cost"),
                    "close_reason": live.get("close_reason"),
                })
            else:
                result.update({"status": "unknown", "ended": False, "error": last_error or None})
            result["verify_required"] = not result["ended"]
        except Exception as e:  # noqa: BLE001
            result.update({"status": "unknown", "ended": False, "verify_required": True, "error": f"{type(e).__name__}: {e}"})
        finally:
            self._finish_shutdown(sh, result)

    def _send_hangup_on_ws(self, sh: _Shutdown, session: _Session) -> bool:
        acquired = session.send_lock.acquire(timeout=0.5)
        if not acquired:
            return False
        try:
            ws = sh.ws
            if ws is None:
                return False
            seq = session.seq
            session.seq += 1
            msg = {
                "type": 5, "live_id": sh.live_id, "conn_id": sh.conn_id, "seq_id": seq,
                "payload": {"hangup": {"hangup_reason": "client_hangup"}},
            }
            ws.send(json.dumps(msg, ensure_ascii=False))
            if self._hangup_settle_s > 0:
                self._sleep(self._hangup_settle_s)
            return True
        except Exception as e:  # noqa: BLE001
            self._log_live({"event": "hangup_send_error", "live_id": sh.live_id, "session_id": sh.session_id, "error": f"{type(e).__name__}: {e}"})
            return False
        finally:
            try:
                session.send_lock.release()
            except RuntimeError:
                pass

    def _hangup_via_new_ws(self, sh: _Shutdown) -> bool:
        if not sh.live_id or not sh.client_secret:
            return False
        ws = None
        try:
            conn_id = f"cleanup-{uuid.uuid4().hex[:12]}"
            qs = urllib.parse.urlencode({"conn_id": conn_id, "client_secret": sh.client_secret})
            url = f"wss://api.vidu.cn/live/v1/external-lives/{sh.live_id}/stream?{qs}"
            ws = self._ws_connect_fn(url, timeout=min(8.0, max(1.0, self._stop_confirm_s)))
            ws.settimeout(1.0)
            ws.send(json.dumps({"type": 1, "live_id": sh.live_id, "conn_id": conn_id, "seq_id": 1, "payload": {"conn_init": {"version": 1}}}, ensure_ascii=False))
            ack_ok = False
            deadline = time.monotonic() + min(4.0, max(0.5, self._stop_confirm_s))
            while time.monotonic() < deadline:
                try:
                    raw = ws.recv()
                except Exception as e:  # noqa: BLE001
                    if type(e).__name__ == "WebSocketTimeoutException":
                        continue
                    break
                if isinstance(raw, bytes):
                    continue
                try:
                    msg = json.loads(raw)
                except Exception:
                    continue
                if isinstance(msg, dict) and msg.get("type") == 2:
                    payload = msg.get("payload")
                    ack_ok = bool(isinstance(payload, dict) and isinstance(payload.get("conn_init_ack"), dict) and payload["conn_init_ack"].get("success") is True)
                    break
            if not ack_ok:
                # 恢复连接先检查 ACK.success；不确认归属前不盲目发挂断
                self._log_live({"event": "cleanup_ack_failed", "live_id": sh.live_id, "reason": sh.reason})
                return False
            ws.send(json.dumps({"type": 5, "live_id": sh.live_id, "conn_id": conn_id, "seq_id": 2, "payload": {"hangup": {"hangup_reason": "client_hangup"}}}, ensure_ascii=False))
            if self._hangup_settle_s > 0:
                self._sleep(self._hangup_settle_s)
            return True
        except Exception as e:  # noqa: BLE001
            self._log_live({"event": "cleanup_hangup_error", "live_id": sh.live_id, "error": f"{type(e).__name__}: {e}"})
            return False
        finally:
            if ws is not None:
                try:
                    ws.close()
                except Exception:
                    pass

    def _finish_shutdown(self, sh: _Shutdown, result: dict) -> None:
        with self._lock:
            session = sh.session
            match_pending = bool(
                self._pending and (
                    (sh.live_id and self._pending.get("live_id") == sh.live_id)
                    or (not sh.live_id and self._pending.get("request_id") == sh.request_id)
                )
            )
            if session is not None and self._shutdown is sh:
                self._shutdown = None
            if session is not None and self._session is session:
                self._session = None
                self._state = "ended" if result.get("ended") else "pending"
                self._verify_required = not result.get("ended")
            elif session is None:
                # pending 清理不改写另一个正在 active 的新场
                if self._state != "active":
                    self._state = "ended" if result.get("ended") else "pending"
                    self._verify_required = not result.get("ended")
            if match_pending:
                p = self._pending
                p["phase"] = "ended" if result.get("ended") else "unknown"
                p["status"] = result.get("status") or "unknown"
                p["verify_required"] = not bool(result.get("ended"))
                if result.get("ended"):
                    p["invalid_record"] = False
                    if sh.live_id and not self._valid_live_id(p.get("live_id")):
                        p["live_id"] = sh.live_id
                    if not (isinstance(p.get("request_id"), str) and p.get("request_id").strip()):
                        p["request_id"] = f"verified-{sh.live_id or 'session'}"
                if sh.session_id:
                    p["session_id"] = sh.session_id
                for k in ("billed_seconds", "credits_cost", "close_reason"):
                    if result.get(k) is not None:
                        p[k] = result.get(k)
                if result.get("error"):
                    p["last_error"] = _scrub_text(result["error"])
                self._live_id = sh.live_id or self._live_id
                self._last_status = result.get("status") or "unknown"
                self._last_billing = {
                    "billed_seconds": result.get("billed_seconds"),
                    "credits_cost": result.get("credits_cost"),
                    "close_reason": result.get("close_reason"),
                }
                if session is None and self._state != "active":
                    self._verify_required = not bool(result.get("ended"))
                if result.get("ended") and self._state == "ended":
                    self._last_error = ""
                self._persist_pending_locked()
            if not result.get("error"):
                result["error"] = None
            result.setdefault("verify_required", not bool(result.get("ended")))
            result["state"] = self._state
            result["active"] = self._state == "active"
            result["idempotent"] = False
            sh.result = result
            self._last_error = _scrub_text(result.get("error") or "") if result.get("error") else self._last_error
            self._log_live({
                "event": "session_stop", "session_id": sh.session_id, "live_id": sh.live_id,
                "status": result.get("status"), "stop_reason": sh.reason,
                "ended": bool(result.get("ended")), "verify_required": bool(result.get("verify_required")),
                "hangup_sent": bool(result.get("hangup_sent")),
                "billed_seconds": result.get("billed_seconds"), "credits_cost": result.get("credits_cost"),
                "close_reason": result.get("close_reason"), "error": result.get("error"),
            })
            sh.done.set()

    def _pending_cleanup(self, live_id: str | None, request_id: str | None, secret: str | None, *, send_hangup: bool, reason: str, wait_timeout: float | None = None) -> dict:
        """对没有活动会话的已创建 live_id 做幂等清理/查账；并发调用共享同一关停流程。"""
        wait_timeout = float(wait_timeout if wait_timeout is not None else self._stop_wait_s)
        if not live_id:
            return {**self.snapshot(private=False), "ok": True, "active": False, "ended": False, "verify_required": True, "status": "unknown", "live_id": None}
        with self._lock:
            key = (live_id, request_id or "")
            sh = self._pending_shutdowns.get(key)
            launch = False
            if sh is not None and not sh.done.is_set():
                pass
            elif sh is not None and sh.done.is_set():
                return sh.result or {**self.snapshot(private=False), "ok": True, "ended": False}
            else:
                sec = secret or self._read_secret_for_live(live_id)
                sh = _Shutdown(
                    session=None, session_id=(self._pending or {}).get("session_id") if self._pending and self._pending.get("live_id") == live_id else None,
                    request_id=request_id, live_id=live_id, client_secret=sec, ws=None, conn_id=None,
                    send_hangup=bool(send_hangup and sec), use_ws_send=False, reason=reason,
                )
                self._pending_shutdowns[key] = sh
                if self._state != "active":
                    self._state = "stopping"
                    self._verify_required = True
                    if self._pending and self._pending.get("live_id") == live_id:
                        self._pending["phase"] = "stopping"
                        self._pending["verify_required"] = True
                        self._persist_pending_locked()
                sh.launched = True
                launch = True
        if launch:
            t = threading.Thread(target=self._run_shutdown, args=(sh,), name=f"vidu-cleanup-{live_id[-6:]}", daemon=True)
            t.start()
        sh.done.wait(timeout=max(0.0, wait_timeout))
        if sh.done.is_set() and sh.result is not None:
            return sh.result
        with self._lock:
            data = self._snapshot_locked(private=False)
        return {
            **data, "ok": True, "active": False, "ended": False, "verify_required": True,
            "status": "unknown", "live_id": live_id, "timeout": True, "stop_reason": reason,
            "billing": {"billed_seconds": None, "credits_cost": None, "close_reason": None},
        }

    def _stale_stop_locked(self, reason: str = "stale_target") -> dict:
        data = self._public_snapshot_locked()
        return {
            "ok": True, "active": bool(data.get("active")), "state": data.get("state"),
            "status": data.get("status"), "verify_required": data.get("verify_required"),
            "stale": True, "stopped": False, "idempotent": True, "ended": data.get("state") == "ended" and not data.get("verify_required"),
            "stop_reason": reason,
        }

    def stop(self, reason: str = "client_hangup", *, session_id: str | None = None, request_id: str | None = None, client_id: str | None = None, target_request_id: str | None = None, wait_timeout: float | None = None) -> dict:
        wait_timeout = float(wait_timeout if wait_timeout is not None else self._stop_wait_s)
        with self._lock:
            state = self._state
            p = dict(self._pending) if self._pending else {}
            session = self._session
            if state == "idle":
                stale = bool(session_id or target_request_id)
                return {**self._public_snapshot_locked(), "ok": True, "active": False, "ended": False, "stale": stale, "stopped": False, "idempotent": True, "stop_reason": reason}
            if state == "starting":
                if session_id:
                    return self._stale_stop_locked("stale_session_while_starting")
                if target_request_id is not None and p.get("request_id") and target_request_id != p.get("request_id"):
                    return self._stale_stop_locked("stale_start_request_id")
                if self._pending is not None:
                    self._pending["cancel_requested"] = True
                    self._persist_pending_locked()
                self._cancel_start_event.set()
                self._log_live({"event": "start_cancel_requested", "request_id": p.get("request_id"), "reason": reason})
                return {
                    "ok": True, "active": False, "state": "starting", "status": "unknown",
                    "verify_required": True, "cancel_requested": True, "stale": False, "stopped": True,
                    "idempotent": False, "stop_reason": reason, "live_id": p.get("live_id"),
                    "request_id": p.get("request_id"), "session_id": None,
                }
            if state == "active" and session is not None:
                if session_id is not None and session_id != session.session_id:
                    return self._stale_stop_locked("stale_session")
                if target_request_id is not None and session.request_id != target_request_id:
                    return self._stale_stop_locked("stale_target_request")
                if client_id is not None and session.client_id and client_id != session.client_id and session_id is None:
                    return self._stale_stop_locked("stale_client")
                sh, launch = self._begin_active_stop_locked(session, reason, send_hangup=True, use_ws_send=True)
            elif state == "stopping":
                sh = self._shutdown
                if sh is None:
                    # 可能是无活动会话的 pending 清理
                    sh = None
                    for cand in self._pending_shutdowns.values():
                        if not cand.done.is_set():
                            sh = cand
                            break
                if sh is None:
                    return {**self._public_snapshot_locked(), "ok": True, "active": False, "stale": False, "stopped": True, "idempotent": True, "stop_reason": reason}
                if session_id is not None and sh.session_id is not None and session_id != sh.session_id:
                    return self._stale_stop_locked("stale_session_during_stop")
                if target_request_id is not None and sh.request_id and target_request_id != sh.request_id:
                    return self._stale_stop_locked("stale_request_during_stop")
                launch = False
            elif state in ("pending", "ended"):
                if session_id is not None and p.get("session_id") and session_id != p.get("session_id"):
                    return self._stale_stop_locked("stale_ended_session")
                if target_request_id is not None and p.get("request_id") and target_request_id != p.get("request_id"):
                    return self._stale_stop_locked("stale_ended_request_id")
                if state == "ended" and not self._verify_required:
                    return {
                        **self._public_snapshot_locked(), "ok": True, "active": False, "ended": True,
                        "stale": False, "stopped": True, "idempotent": True, "stop_reason": reason,
                        "session_id": p.get("session_id"), "request_id": p.get("request_id"),
                        "live_id": p.get("live_id"), "billed_seconds": p.get("billed_seconds"),
                        "credits_cost": p.get("credits_cost"), "close_reason": p.get("close_reason"),
                    }
                if self._pending_shutdowns:
                    for cand in self._pending_shutdowns.values():
                        if not cand.done.is_set() and cand.live_id == p.get("live_id"):
                            sh = cand
                            launch = False
                            break
                    else:
                        sh = None
                else:
                    sh = None
                if sh is None:
                    live_id = p.get("live_id")
                    if not live_id:
                        return {
                            **self._public_snapshot_locked(), "ok": True, "active": False, "ended": False,
                            "stale": False, "stopped": False, "idempotent": True, "stop_reason": reason,
                            "verify_required": True, "error": "missing_live_id_cannot_cleanup", "live_id": None,
                            "session_id": p.get("session_id"), "request_id": p.get("request_id"),
                        }
                    sh = None  # 在锁外调用 _pending_cleanup
            else:
                return {**self._public_snapshot_locked(), "ok": True, "active": False, "stopped": False, "idempotent": True}

        if state == "active":
            if launch:
                self._launch_shutdown(sh)
            return self._wait_shutdown(sh, reason, wait_timeout)
        if state == "stopping":
            if sh is None:
                return {**self.snapshot(private=False), "ok": True, "active": False, "stopped": True, "idempotent": True, "stop_reason": reason}
            return self._wait_shutdown(sh, reason, wait_timeout)
        # pending / ended 待核查
        if state in ("pending", "ended"):
            if sh is not None:
                return self._wait_shutdown(sh, reason, wait_timeout)
            live_id = p.get("live_id")
            secret = self._read_secret_for_live(live_id) if live_id else None
            return self._pending_cleanup(live_id, p.get("request_id"), secret, send_hangup=bool(secret), reason=reason, wait_timeout=wait_timeout)
        return {**self.snapshot(private=False), "ok": True, "active": False, "idempotent": True, "stop_reason": reason}

    def _wait_shutdown(self, sh: _Shutdown, reason: str, wait_timeout: float) -> dict:
        sh.done.wait(timeout=max(0.0, wait_timeout))
        if sh.done.is_set() and sh.result is not None:
            res = dict(sh.result)
            res["stop_reason"] = reason if reason and sh.reason in ("client_hangup",) and res.get("stop_reason") == "client_hangup" else res.get("stop_reason") or reason
            res["turns"] = sh.session.completed_turns if sh.session is not None else 0
            return res
        with self._lock:
            data = self._snapshot_locked(private=False)
        return {
            **data, "ok": True, "active": False, "ended": False, "verify_required": True,
            "status": "unknown", "timeout": True, "stop_reason": reason,
            "live_id": sh.live_id, "session_id": sh.session_id, "request_id": sh.request_id,
            "billed_seconds": None, "credits_cost": None, "close_reason": None, "idempotent": False,
        }

    def shutdown_for_exit(self, timeout: float = 3.0) -> None:
        """进程正常退出时尽力挂断；查账/网络有截止时间；失败则保持仓库外待核查记录。"""
        try:
            with self._lock:
                state = self._state
                ev = self._start_done_event
            if state == "starting":
                with self._lock:
                    if self._pending is not None:
                        self._pending["cancel_requested"] = True
                        self._persist_pending_locked()
                    self._cancel_start_event.set()
                if ev is not None:
                    ev.wait(timeout=max(0.0, timeout))
                with self._lock:
                    state = self._state
                    live_id = self._pending.get("live_id") if self._pending else None
                    request_id = self._pending.get("request_id") if self._pending else None
                if state != "active" and live_id:
                    self._pending_cleanup(live_id, request_id, self._read_secret_for_live(live_id), send_hangup=True, reason="server_shutdown", wait_timeout=timeout)
            elif state in ("active", "stopping", "pending"):
                self.stop(reason="server_shutdown", wait_timeout=timeout)
        except Exception:
            pass

    # ---------- 回合 ----------
    def _cleanup_tts_dir(self) -> None:
        try:
            cutoff = time.time() - max(0.0, TTS_RETENTION_HOURS) * 3600
            for old in self._tts_out_dir.glob("qwen-*"):
                try:
                    if old.is_file() and old.stat().st_mtime < cutoff:
                        old.unlink()
                except OSError:
                    pass
        except OSError:
            pass

    def turn(self, focus: dict, config: dict, *, session_id: str | None = None, request_id: str | None = None, turn_id: str | None = None, client_id: str | None = None, interrupt: bool = False, wait_timeout_s: float | None = None) -> dict:
        if not isinstance(focus, dict):
            focus = {}
        if not isinstance(config, dict):
            config = {}
        if not session_id or not isinstance(session_id, str):
            raise LiveError("session_id required for turn binding", "missing_session_id", 400)
        request_id = str(request_id or uuid.uuid4().hex)[:128]
        turn_id = str(turn_id or request_id)[:128]
        wait_timeout_s = float(wait_timeout_s if wait_timeout_s is not None else self._turn_wait_s)
        kind = focus.get("kind") if focus.get("kind") in ("voice", "paid", "merged", "normal", "opening", "closing", "idle_topic") else "normal"
        focus = {**focus, "kind": kind}
        effective_interrupt = bool(interrupt) or kind == "voice"

        # 入队前固定目标会话/请求/回合；老页面请求在此被拒
        with self._lock:
            session = self._session
            if self._state != "active" or session is None:
                raise LiveError("Vidu session is not active", "not_active", 409, {"session_id": session_id, "stale": True})
            if session.session_id != session_id:
                raise LiveError("stale session", "stale_session", 409, {"stale": True, "session_id": session_id})
            if client_id is not None and session.client_id and client_id != session.client_id:
                raise LiveError("stale page lease", "stale_lease", 409, {"stale": True})
            existing_res = session.req_results.get(request_id)
            existing_fut = session.req_futures.get(request_id)
        if existing_res is not None:
            return dict(existing_res, idempotent=True)
        if existing_fut is not None:
            try:
                return dict(existing_fut.result(timeout=wait_timeout_s))
            except concurrent.futures.TimeoutError:
                return {"ok": False, "error": "turn wait timeout (duplicate request)", "status": "timeout", "session_id": session_id, "request_id": request_id, "turn_id": turn_id}

        type7_plan = None
        with self._lock:
            session = self._session
            if self._state != "active" or session is None or session.session_id != session_id:
                raise LiveError("stale session", "stale_session", 409, {"stale": True, "session_id": session_id})
            if client_id is not None and session.client_id and client_id != session.client_id:
                raise LiveError("stale page lease", "stale_lease", 409, {"stale": True})
            existing_res = session.req_results.get(request_id)
            existing_fut = session.req_futures.get(request_id)
            if existing_res is not None:
                return dict(existing_res, idempotent=True)
            if existing_fut is not None:
                dup_fut = existing_fut
            else:
                dup_fut = None
            if dup_fut is None:
                if effective_interrupt:
                    new_epoch, already = self._prepare_interrupt_locked(session, turn_id)
                    if not already:
                        type7_plan = new_epoch
                expected_gen = session.epoch
                session.turn_seq += 1
                ctx = _TurnContext(
                    session, turn_id=turn_id, request_id=request_id, generation=expected_gen,
                    focus=focus, config=dict(config), seq_no=session.turn_seq,
                )
                waiter = concurrent.futures.Future()
                ctx.waiter = waiter
                session.req_futures[request_id] = waiter
                if session.active_ctx is not None and not effective_interrupt:
                    session.pending_turns.append((ctx, waiter))
                    submit_now = False
                    queued = True
                else:
                    if session.active_ctx is not None:
                        old = session.active_ctx
                        self._resolve_ctx_locked(session, old, "interrupted")
                        old.cancel.set()
                        session.active_ctx = None
                    session.active_ctx = ctx
                    session.active_turn_id = turn_id
                    submit_now = True
                    queued = False
            else:
                ctx = None
                waiter = dup_fut
                submit_now = False
                queued = False
                type7_plan = None
                expected_gen = session.epoch
        if dup_fut is not None:
            try:
                return dict(dup_fut.result(timeout=wait_timeout_s))
            except concurrent.futures.TimeoutError:
                return {"ok": False, "error": "turn wait timeout (duplicate request)", "status": "timeout", "session_id": session_id, "request_id": request_id, "turn_id": turn_id}
        if type7_plan is not None:
            sent, err, stale = self._send_type7(session, expected_generation=type7_plan)
            self._log_live({
                "event": "interrupt", "session_id": session.session_id, "live_id": session.live_id,
                "target_turn_id": turn_id, "local_revoked": True, "type7_sent": bool(sent),
                "error": err or None, "reason": "voice" if kind == "voice" else "interrupt",
            })
            if stale:
                with self._lock:
                    self._resolve_ctx_locked(session, ctx, "stale_interrupt")
                return self._canceled_result(ctx)
        if submit_now:
            try:
                session.executor.submit(self._run_turn, ctx, waiter)
            except Exception as e:  # noqa: BLE001
                with self._lock:
                    session.req_results[request_id] = {"ok": False, "error": f"executor_error: {e}", "session_id": session_id, "request_id": request_id, "turn_id": turn_id}
                    session.active_ctx = None
                    session.active_turn_id = None
                    if not waiter.done():
                        waiter.set_result(session.req_results[request_id])
                return session.req_results[request_id]
        else:
            self._log_live({"event": "turn_queued", "session_id": session.session_id, "live_id": session.live_id, "turn_id": turn_id, "request_id": request_id, "generation": expected_gen})
        try:
            return dict(waiter.result(timeout=wait_timeout_s))
        except concurrent.futures.TimeoutError:
            with self._lock:
                ctx.cancel.set()
                if session.playback and session.playback.get("turn_id") == ctx.turn_id:
                    session.playback["cancel"].set()
            self._log_live({"event": "turn_timeout", "session_id": session.session_id, "live_id": session.live_id, "turn_id": turn_id, "request_id": request_id})
            return {"ok": False, "error": "turn wait timeout", "status": "timeout", "session_id": session_id, "turn_id": turn_id, "request_id": request_id}

    def _run_turn(self, ctx: _TurnContext, waiter: concurrent.futures.Future) -> None:
        result: dict | None = None
        try:
            result = self._execute_turn(ctx)
        except Exception as e:  # noqa: BLE001
            ctx.cancel.set()
            result = {
                "ok": False, "error": f"{type(e).__name__}: {e}", "status": "failed",
                "session_id": ctx.session.session_id, "turn_id": ctx.turn_id,
                "request_id": ctx.request_id, "generation": ctx.generation,
            }
            self._log_live({"event": "turn_error", "session_id": ctx.session.session_id, "live_id": ctx.session.live_id, "turn_id": ctx.turn_id, "request_id": ctx.request_id, "stage": ctx.stage, "error": _scrub_text(result["error"])})
        finally:
            self._complete_turn(ctx, waiter, result or {"ok": False, "error": "no result", "status": "failed"})

    def _complete_turn(self, ctx: _TurnContext, waiter: concurrent.futures.Future, result: dict) -> None:
        session = ctx.session
        with self._lock:
            if ctx.request_id not in session.req_results:
                session.req_results[ctx.request_id] = result
            if len(session.req_results) > 256:
                try:
                    session.req_results.pop(next(iter(session.req_results)))
                except Exception:
                    pass
            if waiter is not None and not waiter.done():
                try:
                    waiter.set_result(result)
                except Exception:
                    pass
            if session.active_ctx is ctx:
                session.active_ctx = None
                session.active_turn_id = None
                # 处理已绑定的排队任务；关闭旧代后丢弃剩余队列
                while session.pending_turns:
                    nctx, nwaiter = session.pending_turns.popleft()
                    if self._ctx_valid_locked(nctx):
                        session.active_ctx = nctx
                        session.active_turn_id = nctx.turn_id
                        try:
                            session.executor.submit(self._run_turn, nctx, nwaiter)
                        except Exception as e:  # noqa: BLE001
                            res = {"ok": False, "error": f"executor_error: {e}", "session_id": session.session_id, "turn_id": nctx.turn_id, "request_id": nctx.request_id}
                            session.req_results[nctx.request_id] = res
                            if not nwaiter.done():
                                nwaiter.set_result(res)
                            session.active_ctx = None
                            session.active_turn_id = None
                            continue
                        break
                    else:
                        self._resolve_ctx_locked(session, nctx, "stale_queued", waiter=nwaiter)

    def _send_thinking_action(self, ctx: _TurnContext) -> None:
        """LLM/TTS 等待期间先发一个轻微思考动作，避免 Vidu 画面完全静止。"""
        session = ctx.session
        with self._lock:
            if not self._ctx_valid_locked(ctx):
                return
            if session.playback is not None:
                return
        text = thinking_motion_for(getattr(session, "gesture_profile", None))
        sent, err, stale = self._send_session_json(
            session,
            lambda live_id, conn_id, seq: {
                "type": 9, "live_id": live_id, "conn_id": conn_id, "seq_id": seq,
                "payload": {"text_msg": {"msg_id": f"thinking-{uuid.uuid4().hex[:12]}", "content": text, "timestamp": int(time.time() * 1000)}},
            },
            expected_generation=ctx.generation,
        )
        self._log_live({
            "event": "thinking_action_sent" if sent else "thinking_action_failed",
            "session_id": session.session_id, "live_id": session.live_id,
            "turn_id": ctx.turn_id, "action": text, "error": None if sent else err,
        })

    def _execute_turn(self, ctx: _TurnContext) -> dict:
        session = ctx.session
        focus = ctx.focus
        kind = focus.get("kind", "normal")
        ctx.stage = "pre_llm"
        if not self._ctx_valid(ctx):
            return self._canceled_result(ctx)
        if self._thinking_action:
            self._send_thinking_action(ctx)
        config = _sanitize_config(ctx.config)
        system = _build_system_prompt(config, getattr(session, "gesture_profile", None))
        user_msg = _focus_prompt(focus, config)
        ctx.user_prompt = user_msg
        with self._lock:
            if not self._ctx_valid_locked(ctx):
                return self._canceled_result(ctx)
            history = list(session.history[-24:])
        messages = [{"role": "system", "content": system}] + history + [{"role": "user", "content": user_msg}]
        llm = self._llm_factory(self._deepseek_key, "deepseek-flash")
        ctx.stage = "llm"
        t0 = self._clock()
        status, data, llm_s, _raw = llm.chat(messages, max_tokens=420, temperature=0.85)
        if not self._ctx_valid(ctx):
            return self._canceled_result(ctx)
        parsed, err = _extract_strict_reply(data)
        bad = status != 200 or parsed is None
        if bad:
            retryable = status in RETRYABLE_STATUS or status == 200
            if not retryable:
                self._log_live({"event": "llm_error", "session_id": session.session_id, "live_id": session.live_id, "turn_id": ctx.turn_id, "request_id": ctx.request_id, "kind": kind, "status": status, "non_retryable": True, "validation_error": err})
                return {"ok": False, "error": f"DeepSeek failed (status {status}，非重试类错误)", "status": "llm_failed", "session_id": session.session_id, "turn_id": ctx.turn_id, "request_id": ctx.request_id}
            if not self._ctx_valid(ctx):
                return self._canceled_result(ctx)
            ctx.stage = "llm_retry"
            raw_first = _model_content(data)
            repair_messages = messages + [
                {"role": "assistant", "content": raw_first or "（空输出）"},
                {"role": "user", "content": "上次输出没有通过校验。请只输出一个合法 JSON 对象，字段为 say/action/emotion/song/motion/gesture，不要代码块、不要任何额外说明。"},
            ]
            status2, data2, llm_s2, _raw2 = llm.chat(repair_messages, max_tokens=420, temperature=0.5)
            llm_s += llm_s2
            if not self._ctx_valid(ctx):
                return self._canceled_result(ctx)
            status, data = status2, data2
            parsed, err = _extract_strict_reply(data)
        if status != 200 or parsed is None:
            # 模型连续给出非 JSON 的纯文本时，保留为 say（仅当不含花括号、避免坏 JSON 进 TTS）；动作/情绪/歌曲用默认值
            if status == 200 and parsed is None:
                fallback_say = _plain_say_fallback(data)
                if fallback_say:
                    parsed = {
                        "say": fallback_say, "action": "none", "emotion": "neutral", "song": False,
                        "motion": "", "gesture": "", "action_sanitized": False, "emotion_sanitized": False,
                    }
                    self._log_live({
                        "event": "llm_plain_text_fallback",
                        "session_id": session.session_id, "live_id": session.live_id,
                        "turn_id": ctx.turn_id, "request_id": ctx.request_id,
                        "kind": kind, "validation_error": err,
                    })
                    err = None
        if status != 200 or parsed is None:
            self._log_live({"event": "llm_error", "session_id": session.session_id, "live_id": session.live_id, "turn_id": ctx.turn_id, "request_id": ctx.request_id, "kind": kind, "status": status, "validation_error": err})
            return {"ok": False, "error": f"DeepSeek failed/rejected (status {status})", "status": "llm_failed", "validation_error": err, "session_id": session.session_id, "turn_id": ctx.turn_id, "request_id": ctx.request_id}
        say = parsed["say"]
        action_key = parsed["action"]
        emotion = parsed["emotion"]
        profile_id = getattr(session, "gesture_profile", None)
        motion = str(parsed.get("motion") or "").strip()
        action_source = "model_motion" if motion else ""
        gesture_id = str(parsed.get("gesture") or "").strip()
        if motion:
            blocked_reason = avoid_reason(profile_id, motion)
            if blocked_reason:
                self._log_live({"event": "action_avoided", "session_id": session.session_id, "live_id": session.live_id, "turn_id": ctx.turn_id, "action": motion, "reason": blocked_reason, "source": "model_motion"})
                motion = ""
                action_source = ""
        if not motion:
            fallback_motion = _action_request_fallback(focus, kind)
            if fallback_motion:
                blocked_reason = avoid_reason(profile_id, fallback_motion)
                if blocked_reason:
                    self._log_live({"event": "action_avoided", "session_id": session.session_id, "live_id": session.live_id, "turn_id": ctx.turn_id, "action": fallback_motion, "reason": blocked_reason, "source": "focus_action_fallback"})
                    fallback_motion = ""
                if fallback_motion:
                    motion = fallback_motion
                    action_source = "focus_action_fallback"
        if not motion and gesture_id and kind not in ("closing", "idle_topic"):
            g = resolve_gesture(profile_id, gesture_id)
            if g:
                gid = str(g.get("id"))
                cooldown = float(g.get("cooldown_s", 20) or 20)
                last = float((getattr(session, "gesture_last", {}) or {}).get(gid, -1e9))
                now_mono = self._clock()
                if now_mono - last >= cooldown and not avoid_reason(profile_id, g.get("motion", "")):
                    motion = str(g.get("motion") or "")
                    action_source = f"gesture:{gid}"
                    if not hasattr(session, "gesture_last") or session.gesture_last is None:
                        session.gesture_last = {}
                    session.gesture_last[gid] = now_mono
                    self._log_live({"event": "gesture_selected", "session_id": session.session_id, "live_id": session.live_id, "turn_id": ctx.turn_id, "kind": kind, "gesture": gid, "label": g.get("label"), "motion": motion})
                else:
                    self._log_live({"event": "gesture_skipped", "session_id": session.session_id, "live_id": session.live_id, "turn_id": ctx.turn_id, "gesture": gid, "reason": "cooldown" if now_mono - last < cooldown else "avoided"})
            else:
                self._log_live({"event": "gesture_skipped", "session_id": session.session_id, "live_id": session.live_id, "turn_id": ctx.turn_id, "gesture": gesture_id, "reason": "unknown_gesture"})
        action_text = motion if motion else ACTION_TEXT.get(action_key, ACTION_TEXT["none"])
        if not motion and kind == "closing":
            action_text = ACTION_TEXT["wave"]
            action_source = "closing_default_wave"
        elif not motion and kind == "idle_topic":
            action_text = ACTION_TEXT["idle"]
            action_source = "idle_topic_default"
        elif not motion and kind == "voice":
            action_text = "看向镜头，认真听主人说话后点头回应"
        if not action_source:
            action_source = "action_key" if action_key != "none" else "default"
        say, say_sanitized = _sanitize_public_say(say)
        if say_sanitized:
            self._log_live({"event": "say_sanitized_internal_terms", "session_id": session.session_id, "live_id": session.live_id, "turn_id": ctx.turn_id})
        ctx.say = say
        ctx.action_text = action_text
        text_blob = " ".join(str(e.get("text", "")) for e in (focus.get("events") or []) if isinstance(e, dict))
        song_requested = bool(focus.get("song_requested")) or bool(re.search(r"唱.*歌|点歌|唱歌", text_blob))
        song_available = SONG_AVAILABLE
        song = False  # 能力关闭：绝不返回已安排播放
        if parsed["action_sanitized"]:
            self._log_live({"event": "reply_sanitized", "session_id": session.session_id, "live_id": session.live_id, "turn_id": ctx.turn_id, "field": "action"})
        if parsed["emotion_sanitized"]:
            self._log_live({"event": "reply_sanitized", "session_id": session.session_id, "live_id": session.live_id, "turn_id": ctx.turn_id, "field": "emotion"})
        if parsed["song"] and not song_available:
            self._log_live({"event": "song_capability_blocked", "session_id": session.session_id, "live_id": session.live_id, "turn_id": ctx.turn_id})
        if action_source == "focus_action_fallback":
            self._log_live({"event": "action_fallback_from_focus", "session_id": session.session_id, "live_id": session.live_id, "turn_id": ctx.turn_id, "kind": kind, "action": action_text})

        # 生产默认：分句流式 TTS（首句先发、动作提前发 type=9）；测试注入假 TTS 时保留旧整段路径
        if self._streaming_tts:
            return self._run_streaming_tts_turn(
                ctx=ctx, session=session, say=say, action_text=action_text,
                action_key=action_key, emotion=emotion, llm_s=llm_s, t0=t0,
                kind=kind, parsed=parsed, song_requested=song_requested, action_source=action_source,
            )

        # TTS
        ctx.stage = "tts"
        if not self._ctx_valid(ctx):
            return self._canceled_result(ctx)
        self._cleanup_tts_dir()
        voice = self._voice_id_fn(self._voice_file)
        tts_t0 = self._clock()
        tts_info = self._tts_fn(say, self._tts_out_dir, voice=voice, key_file=self._tts_key)
        tts_s = self._clock() - tts_t0
        if not self._ctx_valid(ctx):
            return self._canceled_result(ctx)
        pcm = Path(tts_info["pcm_path"]).read_bytes()
        if not pcm:
            return {"ok": False, "error": "empty TTS PCM", "status": "tts_failed", "session_id": session.session_id, "turn_id": ctx.turn_id, "request_id": ctx.request_id}
        audio_duration = len(pcm) / 2 / 24.0 / 1000.0
        ctx.audio_duration_s = audio_duration

        # 新一轮开始前取消仍在播放的旧轮（仅限当前有效上下文），并发一次 type7
        need_type7 = False
        with self._lock:
            if not self._ctx_valid_locked(ctx):
                return self._canceled_result(ctx)
            if session.playback is not None and session.playback.get("turn_id") != ctx.turn_id:
                session.playback["cancel"].set()
                need_type7 = True
        if need_type7:
            sent, err, stale = self._send_type7(session, expected_generation=ctx.generation)
            if stale:
                return self._canceled_result(ctx)
            if not sent:
                self._log_live({"event": "type7_before_turn_failed", "session_id": session.session_id, "live_id": session.live_id, "turn_id": ctx.turn_id, "error": err})

        ctx.stage = "send_action"
        if action_text:
            sent, err, stale = self._send_session_json(
                session,
                lambda live_id, conn_id, seq: {
                    "type": 9, "live_id": live_id, "conn_id": conn_id, "seq_id": seq,
                    "payload": {"text_msg": {"msg_id": f"action-{uuid.uuid4().hex[:12]}", "content": action_text, "timestamp": int(time.time() * 1000)}},
                },
                expected_generation=ctx.generation,
            )
            if not sent:
                return self._canceled_result(ctx) if stale else {"ok": False, "error": f"send action failed: {err}", "status": "send_failed", "session_id": session.session_id, "turn_id": ctx.turn_id, "request_id": ctx.request_id}
            action_gap = 0.08
            self._sleep(action_gap)
            if not self._ctx_valid(ctx):
                return self._canceled_result(ctx)
        ctx.stage = "send_text"
        sent, err, stale = self._send_session_json(
            session,
            lambda live_id, conn_id, seq: {
                "type": 10, "live_id": live_id, "conn_id": conn_id, "seq_id": seq,
                "payload": {"text_msg": {"msg_id": f"reply-{uuid.uuid4().hex[:12]}", "content": say, "timestamp": int(time.time() * 1000)}},
            },
            expected_generation=ctx.generation,
        )
        if not sent:
            return self._canceled_result(ctx) if stale else {"ok": False, "error": f"send text failed: {err}", "status": "send_failed", "session_id": session.session_id, "turn_id": ctx.turn_id, "request_id": ctx.request_id}
        total_to_play_s = round(self._clock() - t0, 2)
        result = {
            "ok": True,
            "turn": ctx.seq_no,
            "say": say,
            "action": action_text,
            "action_key": action_key,
            "action_source": action_source,
            "emotion": emotion,
            "song": False,
            "song_available": False,
            "song_requested": bool(song_requested),
            "audio_duration_s": round(audio_duration, 3),
            "timings": {
                "llm_s": round(llm_s, 2),
                "tts_s": round(tts_s, 2),
                "total_to_play_s": total_to_play_s,
                "action_gap_s": 0.08,
            },
            "tts": {k: tts_info.get(k) for k in ("voice", "audio_duration_s", "tts_s", "ffmpeg_s")},
            "parse_error": None,
            "validation_warnings": {"action_sanitized": parsed["action_sanitized"], "emotion_sanitized": parsed["emotion_sanitized"]},
            "session_id": session.session_id,
            "turn_id": ctx.turn_id,
            "request_id": ctx.request_id,
            "generation": ctx.generation,
            "status": "playing",
        }
        ctx.stage = "start_playback"
        with self._lock:
            if not self._ctx_valid_locked(ctx):
                return self._canceled_result(ctx)
            playback = {
                "turn_id": ctx.turn_id, "cancel": ctx.cancel, "total_bytes": len(pcm), "sent_bytes": 0,
                "started_mono": self._clock(), "status": "starting",
            }
            session.playback = playback
            play_thread = threading.Thread(target=self._stream_pcm, args=(ctx, pcm, playback, audio_duration), name=f"vidu-play-{session.session_id[:6]}", daemon=True)
            playback["thread"] = play_thread
        play_thread.start()
        self._log_live({
            "event": "turn", "session_id": session.session_id, "live_id": session.live_id,
            "turn_id": ctx.turn_id, "request_id": ctx.request_id, "kind": kind,
            "reason_kind": kind, "say": say, "action": action_text, "action_source": action_source, "emotion": emotion,
            "song": False, "song_requested": bool(song_requested),
            "audio_duration_s": result["audio_duration_s"], "timings": result["timings"],
            "parse_error": None, "status": "playing",
        })
        return result

    def _run_streaming_tts_turn(self, *, ctx, session, say, action_text, action_key, emotion, llm_s, t0, kind, parsed, song_requested, action_source="model"):
        """分句流式 TTS：先合成首句，再把动作/文本与首段 PCM 紧挨着发送（动作与语音同起点），后续句子边合成边发。"""
        ctx.stage = "stream_tts"
        if not self._ctx_valid(ctx):
            return self._canceled_result(ctx)
        self._cleanup_tts_dir()
        voice = self._voice_id_fn(self._voice_file)
        segments = _split_say_segments(say)
        if not segments:
            return {"ok": False, "error": "empty TTS segments", "status": "tts_failed", "session_id": session.session_id, "turn_id": ctx.turn_id, "request_id": ctx.request_id}

        need_type7 = False
        with self._lock:
            if not self._ctx_valid_locked(ctx):
                return self._canceled_result(ctx)
            if session.playback is not None and session.playback.get("turn_id") != ctx.turn_id:
                session.playback["cancel"].set()
                need_type7 = True
        if need_type7:
            sent7, err7, stale7 = self._send_type7(session, expected_generation=ctx.generation)
            if stale7:
                return self._canceled_result(ctx)
            if not sent7:
                self._log_live({"event": "type7_before_turn_failed", "session_id": session.session_id, "live_id": session.live_id, "turn_id": ctx.turn_id, "error": err7})

        # 先合成首句 PCM，再把动作/文本与首段 PCM 紧挨着发，尽量让动作和语音同时开始
        ctx.stage = "tts"
        first_t0 = self._clock()
        first_info = self._tts_fn(segments[0], self._tts_out_dir, voice=voice, key_file=self._tts_key)
        first_tts_s = self._clock() - first_t0
        if not self._ctx_valid(ctx):
            return self._canceled_result(ctx)
        first_pcm = Path(first_info["pcm_path"]).read_bytes()
        if not first_pcm:
            return {"ok": False, "error": "empty TTS PCM", "status": "tts_failed", "session_id": session.session_id, "turn_id": ctx.turn_id, "request_id": ctx.request_id}
        first_duration = len(first_pcm) / 2 / 24.0 / 1000.0

        action_gap = 0.05
        ctx.stage = "send_action"
        if action_text:
            sent, err, stale = self._send_session_json(
                session,
                lambda live_id, conn_id, seq: {
                    "type": 9, "live_id": live_id, "conn_id": conn_id, "seq_id": seq,
                    "payload": {"text_msg": {"msg_id": f"action-{uuid.uuid4().hex[:12]}", "content": action_text, "timestamp": int(time.time() * 1000)}},
                },
                expected_generation=ctx.generation,
            )
            if not sent:
                return self._canceled_result(ctx) if stale else {"ok": False, "error": f"send action failed: {err}", "status": "send_failed", "session_id": session.session_id, "turn_id": ctx.turn_id, "request_id": ctx.request_id}
            self._sleep(action_gap)
            if not self._ctx_valid(ctx):
                return self._canceled_result(ctx)

        ctx.stage = "send_text"
        sent, err, stale = self._send_session_json(
            session,
            lambda live_id, conn_id, seq: {
                "type": 10, "live_id": live_id, "conn_id": conn_id, "seq_id": seq,
                "payload": {"text_msg": {"msg_id": f"reply-{uuid.uuid4().hex[:12]}", "content": say, "timestamp": int(time.time() * 1000)}},
            },
            expected_generation=ctx.generation,
        )
        if not sent:
            return self._canceled_result(ctx) if stale else {"ok": False, "error": f"send text failed: {err}", "status": "send_failed", "session_id": session.session_id, "turn_id": ctx.turn_id, "request_id": ctx.request_id}
        rest_chars = sum(len(x) for x in segments[1:])
        estimated_total = first_duration + (rest_chars / 2.7 + 0.35 * len(segments[1:]) if segments[1:] else 0.0)
        estimated_total = max(first_duration, estimated_total)
        ctx.audio_duration_s = estimated_total
        total_to_play_s = round(self._clock() - t0, 2)
        result = {
            "ok": True,
            "turn": ctx.seq_no,
            "say": say,
            "action": action_text,
            "action_key": action_key,
            "action_source": action_source,
            "emotion": emotion,
            "song": False,
            "song_available": False,
            "song_requested": bool(song_requested),
            "audio_duration_s": round(estimated_total, 3),
            "remaining_audio_s": round(estimated_total, 3),
            "streaming_tts": True,
            "action_voice_sync": "action_and_text_sent_just_before_first_pcm",
            "segments": len(segments),
            "first_segment_audio_s": round(first_duration, 3),
            "timings": {
                "llm_s": round(llm_s, 2),
                "tts_s": round(first_tts_s, 2),
                "tts_first_s": round(first_tts_s, 2),
                "total_to_play_s": total_to_play_s,
                "action_gap_s": action_gap,
            },
            "tts": {k: first_info.get(k) for k in ("voice", "speech_rate", "audio_duration_s", "tts_s", "ffmpeg_s")},
            "parse_error": None,
            "validation_warnings": {"action_sanitized": parsed["action_sanitized"], "emotion_sanitized": parsed["emotion_sanitized"]},
            "session_id": session.session_id,
            "turn_id": ctx.turn_id,
            "request_id": ctx.request_id,
            "generation": ctx.generation,
            "status": "playing",
        }
        ctx.stage = "start_playback"
        with self._lock:
            if not self._ctx_valid_locked(ctx):
                return self._canceled_result(ctx)
            playback = {
                "turn_id": ctx.turn_id, "cancel": ctx.cancel, "total_bytes": len(first_pcm), "sent_bytes": 0,
                "started_mono": self._clock(), "status": "starting", "streaming_tts": True,
            }
            session.playback = playback
            play_thread = threading.Thread(
                target=self._stream_pcm_segments,
                args=(ctx, segments[1:], first_pcm, playback, voice, first_duration),
                name=f"vidu-play-{session.session_id[:6]}", daemon=True,
            )
            playback["thread"] = play_thread
        play_thread.start()
        self._log_live({
            "event": "turn", "session_id": session.session_id, "live_id": session.live_id,
            "turn_id": ctx.turn_id, "request_id": ctx.request_id, "kind": kind,
            "reason_kind": kind, "say": say, "action": action_text, "action_source": action_source, "emotion": emotion,
            "song": False, "song_requested": bool(song_requested),
            "audio_duration_s": result["audio_duration_s"], "timings": result["timings"],
            "parse_error": None, "status": "playing", "streaming_tts": True, "segments": len(segments),
            "action_voice_sync": "action_and_text_sent_just_before_first_pcm",
        })
        return result

    def _stream_pcm_segments(self, ctx: _TurnContext, rest_segments: list[str], first_pcm: bytes, playback: dict, voice: str, first_duration: float) -> None:
        """播放线程：先发首段 PCM，同时后台并行合成后续句子并续发；历史仅在全部发完后写入。"""
        session = ctx.session
        sent = 0
        status = "starting"
        error = ""
        started = self._clock()
        chunk_bytes = max(2, self._pcm_chunk_bytes)
        interval = max(0.0, self._pcm_chunk_interval_s)
        total_pcm_bytes = len(first_pcm)
        actual_duration = first_duration
        seg_q: queue.Queue = queue.Queue()
        _END = object()

        def producer() -> None:
            for seg in rest_segments:
                if not self._ctx_valid(ctx):
                    break
                seg_t0 = self._clock()
                try:
                    info = self._tts_fn(seg, self._tts_out_dir, voice=voice, key_file=self._tts_key)
                    if not self._ctx_valid(ctx):
                        break
                    pcm = Path(info["pcm_path"]).read_bytes()
                    if not pcm:
                        raise RuntimeError("empty TTS segment PCM")
                    seg_d = len(pcm) / 2 / 24.0 / 1000.0
                    seg_q.put(("pcm", pcm, seg, seg_d, round(self._clock() - seg_t0, 2)))
                except Exception as e:  # noqa: BLE001
                    seg_q.put(("error", f"{type(e).__name__}: {e}"))
                    break
            seg_q.put(_END)

        if not self._ctx_valid(ctx):
            status = "interrupted"
        else:
            with self._lock:
                if session.playback is playback:
                    playback["status"] = "playing"
                    playback["first_pcm_mono"] = started
            self._log_live({
                "event": "playback_start", "session_id": session.session_id, "live_id": session.live_id,
                "turn_id": ctx.turn_id, "request_id": ctx.request_id, "total_bytes": total_pcm_bytes,
                "original_audio_s": round(actual_duration, 3), "playback_status": "started",
                "streaming_tts": True,
            })

        def _send_block(pcm: bytes) -> bool:
            nonlocal sent, status, error
            for offset in range(0, len(pcm), chunk_bytes):
                if not self._ctx_valid(ctx):
                    status = "interrupted"
                    return False
                chunk = pcm[offset:offset + chunk_bytes]
                if not self._send_session_binary(ctx, chunk):
                    status = "interrupted" if not self._ctx_valid(ctx) else "error"
                    if status == "error":
                        error = "ws_send_failed"
                    return False
                sent += len(chunk)
                with self._lock:
                    if session.playback is playback:
                        playback["sent_bytes"] = sent
                if offset + chunk_bytes < len(pcm):
                    self._sleep(interval)
            return True

        producer_thread = None
        try:
            if status != "interrupted":
                if rest_segments:
                    producer_thread = threading.Thread(target=producer, name=f"vidu-tts-{session.session_id[:6]}", daemon=True)
                    producer_thread.start()
                else:
                    seg_q.put(_END)
                if _send_block(first_pcm):
                    while True:
                        if not self._ctx_valid(ctx):
                            status = "interrupted"
                            break
                        try:
                            item = seg_q.get(timeout=0.2)
                        except queue.Empty:
                            # 仍在等待下一句 TTS 合成：记录潜在空隙，继续等待
                            continue
                        if item is _END:
                            break
                        if item[0] == "error":
                            raise RuntimeError(f"TTS segment failed: {item[1]}")
                        _, pcm, seg, seg_d, seg_tts_s = item
                        actual_duration += seg_d
                        total_pcm_bytes += len(pcm)
                        with self._lock:
                            if session.playback is playback:
                                playback["total_bytes"] = total_pcm_bytes
                        self._log_live({
                            "event": "tts_segment", "session_id": session.session_id, "live_id": session.live_id,
                            "turn_id": ctx.turn_id, "segment_chars": len(seg), "segment_audio_s": round(seg_d, 3),
                            "tts_s": seg_tts_s,
                        })
                        if not _send_block(pcm):
                            break
            if status == "starting":
                status = "sent"
            if status == "sent":
                for _ in range(max(0, self._pcm_tail_chunks)):
                    if not self._ctx_valid(ctx):
                        status = "interrupted_after_send"
                        break
                    self._sleep(interval)
        except Exception as e:  # noqa: BLE001
            status = "error"
            error = f"{type(e).__name__}: {e}"
        final_status = status
        with self._lock:
            valid_now = self._ctx_valid_locked(ctx)
            if final_status in ("sent", "interrupted_after_send"):
                if final_status == "sent" and valid_now:
                    session.completed_turns += 1
                    session.last_turn = {
                        "turn": ctx.seq_no, "say": ctx.say, "action": ctx.action_text,
                        "audio_duration_s": round(actual_duration, 3), "status": "sent",
                        "sent_bytes": sent, "total_bytes": total_pcm_bytes, "streaming_tts": True,
                    }
                    session.history.extend([
                        {"role": "user", "content": ctx.user_prompt},
                        {"role": "assistant", "content": ctx.say},
                    ])
                    if len(session.history) > 48:
                        session.history = session.history[-48:]
                else:
                    final_status = "interrupted"
            if session.playback is playback:
                playback["status"] = final_status
                playback["sent_bytes"] = sent
                playback["total_bytes"] = total_pcm_bytes
                playback["ended_mono"] = self._clock()
                playback["error"] = error or None
                session.last_playback = {
                    "turn_id": ctx.turn_id, "status": final_status, "sent_bytes": sent,
                    "total_bytes": total_pcm_bytes, "ended_mono": playback["ended_mono"],
                    "sent_ms": round(sent / 2 / 24.0, 1), "error": error or None,
                }
                if final_status in ("sent", "interrupted", "interrupted_after_send", "error"):
                    session.playback = None
        self._log_live({
            "event": "playback_end", "session_id": session.session_id, "live_id": session.live_id,
            "turn_id": ctx.turn_id, "request_id": ctx.request_id, "playback_status": final_status,
            "sent_bytes": sent, "total_bytes": total_pcm_bytes,
            "sent_ms": round(sent / 2 / 24.0, 1), "original_audio_s": round(actual_duration, 3),
            "elapsed_s": round(self._clock() - started, 2), "error": error or None,
            "history_written": bool(final_status == "sent" and valid_now),
            "streaming_tts": True,
        })

    def _stream_pcm(self, ctx: _TurnContext, pcm: bytes, playback: dict, audio_duration: float) -> None:
        session = ctx.session
        sent = 0
        status = "starting"
        error = ""
        started = self._clock()
        chunk_bytes = max(2, self._pcm_chunk_bytes)
        interval = max(0.0, self._pcm_chunk_interval_s)
        if not self._ctx_valid(ctx):
            status = "interrupted"
        else:
            with self._lock:
                if session.playback is playback:
                    playback["status"] = "playing"
                    playback["first_pcm_mono"] = started
            self._log_live({
                "event": "playback_start", "session_id": session.session_id, "live_id": session.live_id,
                "turn_id": ctx.turn_id, "request_id": ctx.request_id, "total_bytes": len(pcm),
                "original_audio_s": round(audio_duration, 3), "playback_status": "started",
            })
        try:
            if status != "interrupted":
                for offset in range(0, len(pcm), chunk_bytes):
                    if not self._ctx_valid(ctx):
                        status = "interrupted"
                        break
                    chunk = pcm[offset:offset + chunk_bytes]
                    if not self._send_session_binary(ctx, chunk):
                        status = "interrupted" if not self._ctx_valid(ctx) else "error"
                        if status == "error":
                            error = "ws_send_failed"
                        break
                    sent += len(chunk)
                    with self._lock:
                        if session.playback is playback:
                            playback["sent_bytes"] = sent
                    if offset + chunk_bytes < len(pcm):
                        self._sleep(interval)
                if status == "starting":
                    # 所有 PCM 已发完：保留尾部缓冲，不把“已发送”当作“观众已听清”
                    status = "sent"
                if status == "sent":
                    for _ in range(max(0, self._pcm_tail_chunks)):
                        if not self._ctx_valid(ctx):
                            status = "interrupted_after_send"
                            break
                        self._sleep(interval)
        except Exception as e:  # noqa: BLE001
            status = "error"
            error = f"{type(e).__name__}: {e}"
        final_status = status
        with self._lock:
            valid_now = self._ctx_valid_locked(ctx)
            if final_status in ("sent", "interrupted_after_send"):
                if final_status == "sent" and valid_now:
                    # 仅在仍属当前有效会话且完整发送后写入已说历史
                    session.completed_turns += 1
                    session.last_turn = {
                        "turn": ctx.seq_no, "say": ctx.say, "action": ctx.action_text,
                        "audio_duration_s": round(audio_duration, 3), "status": "sent",
                        "sent_bytes": sent, "total_bytes": len(pcm),
                    }
                    session.history.extend([
                        {"role": "user", "content": ctx.user_prompt},
                        {"role": "assistant", "content": ctx.say},
                    ])
                    if len(session.history) > 48:
                        session.history = session.history[-48:]
                else:
                    final_status = "interrupted"
            if session.playback is playback:
                playback["status"] = final_status
                playback["sent_bytes"] = sent
                playback["ended_mono"] = self._clock()
                playback["error"] = error or None
                session.last_playback = {
                    "turn_id": ctx.turn_id, "status": final_status, "sent_bytes": sent,
                    "total_bytes": len(pcm), "ended_mono": playback["ended_mono"],
                    "sent_ms": round(sent / 2 / 24.0, 1), "error": error or None,
                }
                if final_status in ("sent", "interrupted", "interrupted_after_send", "error"):
                    session.playback = None
        self._log_live({
            "event": "playback_end", "session_id": session.session_id, "live_id": session.live_id,
            "turn_id": ctx.turn_id, "request_id": ctx.request_id, "playback_status": final_status,
            "sent_bytes": sent, "total_bytes": len(pcm),
            "sent_ms": round(sent / 2 / 24.0, 1), "original_audio_s": round(audio_duration, 3),
            "elapsed_s": round(self._clock() - started, 2), "error": error or None,
            "history_written": bool(final_status == "sent" and valid_now),
        })


ENGINE = LiveEngine()
