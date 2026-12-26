"""DeepSeek 对话客户端。结构化解析与重试由直播引擎管理。"""
from __future__ import annotations

import json
import time
import urllib.error
import urllib.request
from pathlib import Path

BASE_URL = "https://api.deepseek.com"


class LLMClient:
    def __init__(self, key_file: Path, model: str = "deepseek-flash", base_url: str = BASE_URL):
        self.model = model
        self.base_url = base_url.rstrip("/")
        self._key = Path(key_file).read_text(encoding="utf-8").strip()
        if not self._key:
            raise ValueError("empty api key")

    def chat(self, messages: list[dict], max_tokens: int = 1024, temperature: float = 0.85) -> tuple[int, dict | None, float, str]:
        payload = {
            "model": self.model,
            "messages": messages,
            "temperature": temperature,
            "max_tokens": max_tokens,
            "stream": False,
        }
        req = urllib.request.Request(
            f"{self.base_url}/chat/completions",
            data=json.dumps(payload, ensure_ascii=False).encode("utf-8"),
            headers={
                "Content-Type": "application/json",
                "Authorization": f"Bearer {self._key}",
            },
            method="POST",
        )
        start = time.monotonic()
        status = 0
        raw_text = ""
        try:
            with urllib.request.urlopen(req, timeout=30) as resp:
                status = getattr(resp, "status", 200)
                raw_text = resp.read().decode("utf-8", "replace")
        except urllib.error.HTTPError as e:
            status = e.code
            raw_text = e.read().decode("utf-8", "replace")
        except Exception as e:  # noqa: BLE001
            status = 0
            raw_text = f"request_error: {type(e).__name__}: {e}"
        elapsed = round(time.monotonic() - start, 3)
        try:
            data = json.loads(raw_text) if raw_text else None
        except Exception:
            data = None
        return status, data, elapsed, raw_text
