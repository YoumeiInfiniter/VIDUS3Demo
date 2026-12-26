#!/usr/bin/env python3
"""人物动作库：分层管理待机动作、对话动作与避免动作。

- idle_motion：仅静默待机时交给 Vidu（由 profile 决定）
- conversation_gestures：正常交互时可供 LLM 选择的轻微动作（gesture id → type9 文本）
- avoid_actions：明确不要发送给 Vidu 的高风险/出戏动作
"""
from __future__ import annotations

import json
import random
import re
from pathlib import Path

HERE = Path(__file__).resolve().parent
LIB_PATH = HERE / "gestures" / "gesture_library.json"


def load_library() -> dict:
    try:
        data = json.loads(LIB_PATH.read_text(encoding="utf-8"))
        if isinstance(data, dict) and isinstance(data.get("profiles"), dict) and data["profiles"]:
            return data
    except Exception:
        pass
    return {"version": 1, "default_profile": "general_live", "profiles": {}}


def default_profile_id() -> str:
    lib = load_library()
    pid = lib.get("default_profile")
    if isinstance(pid, str) and pid in lib.get("profiles", {}):
        return pid
    return next(iter(lib.get("profiles", {})), "general_live")


def normalize_profile(profile_id: str | None) -> str:
    lib = load_library()
    pid = str(profile_id or "").strip()
    if pid in lib.get("profiles", {}):
        return pid
    return default_profile_id()


def get_profile(profile_id: str | None) -> dict:
    lib = load_library()
    return lib.get("profiles", {}).get(normalize_profile(profile_id), {})


def get_profile_label(profile_id: str | None) -> str:
    prof = get_profile(profile_id)
    return str(prof.get("label") or normalize_profile(profile_id))


def thinking_motion_for(profile_id: str | None) -> str:
    prof = get_profile(profile_id)
    t = str(prof.get("thinking_motion") or "").strip()
    return t or "自然看向镜头，轻轻歪一下头，身体保持轻微呼吸晃动，像在思考怎么回应"


def idle_motion_for(profile_id: str | None) -> dict:
    prof = get_profile(profile_id)
    im = prof.get("idle_motion")
    if isinstance(im, dict):
        return json.loads(json.dumps(im, ensure_ascii=False))
    return {}


def public_library() -> dict:
    lib = load_library()
    return {"ok": True, "version": lib.get("version", 1), "default_profile": default_profile_id(),
            "profiles": lib.get("profiles", {})}


def prompt_gesture_lines(profile_id: str | None) -> str:
    prof = get_profile(profile_id)
    lines = []
    for g in prof.get("conversation_gestures", []):
        if not isinstance(g, dict) or not g.get("id") or not g.get("motion"):
            continue
        ctx = "、".join(g.get("contexts") or [])
        req = "（需要对应手持物参考图）" if g.get("requires") == "object_reference" else ""
        lines.append(f"- {g['id']}（{g.get('label', g['id'])}）：{g.get('motion')}{req}" + (f"；适合：{ctx}" if ctx else ""))
    return "\n".join(lines)


def resolve_gesture(profile_id: str | None, gesture_id: str | None) -> dict | None:
    gid = str(gesture_id or "").strip()
    if not gid:
        return None
    for g in get_profile(profile_id).get("conversation_gestures", []):
        if isinstance(g, dict) and str(g.get("id")) == gid:
            return g
    return None


def avoid_reason(profile_id: str | None, text: str) -> str | None:
    blob = str(text or "")
    if not blob:
        return None
    for item in get_profile(profile_id).get("avoid_actions", []):
        try:
            pat = item.get("pattern") if isinstance(item, dict) else None
            if pat and re.search(pat, blob):
                return str(item.get("reason") or "avoided")
        except re.error:
            continue
    return None


def pick_gesture(profile_id: str | None, *, exclude: set[str] | None = None, rng=None) -> dict | None:
    gestures = [g for g in get_profile(profile_id).get("conversation_gestures", [])
                if isinstance(g, dict) and g.get("id") and g.get("motion") and (not exclude or g.get("id") not in exclude)]
    if not gestures:
        return None
    weights = [max(0.05, float(g.get("weight", 1.0) or 1.0)) for g in gestures]
    return (rng or random).choices(gestures, weights=weights, k=1)[0]
