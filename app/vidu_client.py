"""Vidu 组件版会话创建、状态查询与本地持久化。"""
from __future__ import annotations

import base64
import json
import mimetypes
import os
import urllib.error
import urllib.request
import uuid
from pathlib import Path

CACHE_ROOT = Path.home() / ".vidus3demo" / "Vidu"
KEY_FILE = CACHE_ROOT / "vidu_api_key"
API_BASE = "https://api.vidu.cn"

PERSONA = """你是《万物就业事务所》的直播主持人小满。性格幽默活泼、嘴碎、爱玩梗，像真人主播一样边说边想，可以有废话、补充、小改口，不要念稿或机械微笑。说话时自然看向镜头，配合小幅手势、点头、歪头、思考等表情与小动作，不要僵直地盯着镜头。节目内容是替“不合格物品”找工作；允许出难题、改判和拒绝，但不拿观众当笑柄。"""


def _key() -> str:
    key = KEY_FILE.read_text(encoding="utf-8").strip().strip('"').strip("'")
    if key.startswith("Token "):
        key = key[len("Token "):].strip()
    if not key:
        raise RuntimeError("Vidu key empty")
    return key


def _request(method: str, path: str, payload: dict | None = None, timeout: int = 60) -> tuple[int, dict | None, str]:
    url = API_BASE + path
    data = None if payload is None else json.dumps(payload, ensure_ascii=False).encode("utf-8")
    req = urllib.request.Request(
        url,
        data=data,
        headers={
            "Authorization": f"Token {_key()}",
            "Content-Type": "application/json",
        },
        method=method,
    )
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            body = resp.read().decode("utf-8", "replace")
            status = getattr(resp, "status", 200)
    except urllib.error.HTTPError as e:
        status = e.code
        body = e.read().decode("utf-8", "replace")
    try:
        obj = json.loads(body) if body else None
    except Exception:
        obj = None
    return status, obj, body


def _sanitize_session(resp: dict) -> dict:
    live = resp.get("live") or {}
    rtc = resp.get("managed_rtc") or {}
    return {
        "live": {k: live.get(k) for k in ("id", "status", "model", "resolution", "call_mode", "trace_id")},
        "managed_rtc": {
            "provider": rtc.get("provider"),
            "app_id": rtc.get("app_id"),
            "channel_id": rtc.get("channel_id"),
            "user_id": rtc.get("user_id"),
            "token_present": bool(rtc.get("token")),
            "token_expire_at": rtc.get("token_expire_at"),
        },
        "client_secret_present": bool(resp.get("client_secret")),
    }


def _write_atomic(path: Path, text: str, mode: int = 0o600) -> None:
    """原子写文件，避免中途崩溃留下半截会话线索。"""
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(f".{path.name}.{os.getpid()}.{uuid.uuid4().hex[:6]}.tmp")
    try:
        tmp.write_text(text, encoding="utf-8")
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


def create_session(
    image_path: Path,
    out_session: Path,
    redacted_out: Path | None,
    resolution: str,
    recording: bool,
    idle_motion: dict | None = None,
) -> dict:
    image_path = Path(image_path)
    mime = mimetypes.guess_type(str(image_path))[0] or "image/png"
    data = base64.b64encode(image_path.read_bytes()).decode("ascii")
    payload = {
        "model": "vidu-s3",
        "resolution": resolution,
        "image_uri": f"data:{mime};base64,{data}",
        "persona": PERSONA,
        "managed_rtc": {"provider": "artc", "enable_recording": bool(recording)},
    }
    if idle_motion:
        payload["idle_motion"] = idle_motion
    create_timeout = int(float(os.environ.get("VIDU_CREATE_TIMEOUT_SECONDS", "120") or 120))
    status, obj, body = _request("POST", "/live/s_avatar/component", payload, timeout=create_timeout)
    # 任何创建响应（包括非 2xx 但带线索的 JSON）都只在内存判断；可捕获异常，不用 SystemExit。
    if not isinstance(obj, dict) or status not in (200, 201):
        # 若响应体本身带 live/id，也留作仓库外线索，便于核查供应商是否已建会话。
        if isinstance(obj, dict) and obj.get("live"):
            _write_atomic(out_session, json.dumps(obj, ensure_ascii=False, indent=2) + "\n")
        raise RuntimeError(f"create session failed HTTP {status}")
    # 先原子落盘保留线索，再校验字段；失败可被上层捕获并转入待核查/清理。
    _write_atomic(out_session, json.dumps(obj, ensure_ascii=False, indent=2) + "\n")
    live = obj.get("live") or {}
    if not isinstance(live, dict) or not live.get("id"):
        raise RuntimeError("create session response missing live.id")
    if live.get("model") != "vidu-s3":
        raise RuntimeError(f"unexpected model: {live.get('model')}")
    safe = _sanitize_session(obj)
    if redacted_out:
        redacted_out = Path(redacted_out)
        redacted_out.parent.mkdir(parents=True, exist_ok=True)
        tmp = redacted_out.with_name(f".{redacted_out.name}.{os.getpid()}.tmp")
        tmp.write_text(json.dumps(safe, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
        os.replace(tmp, redacted_out)
    return safe


def get_live(live_id: str, timeout: int = 15) -> tuple[int, dict | None]:
    status, obj, _ = _request("GET", f"/live/v1/lives/{live_id}", None, timeout=timeout)
    return status, obj
