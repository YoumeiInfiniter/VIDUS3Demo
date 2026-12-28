"""Opt-in, single-show embedding cache. Only the worker may do I/O."""
from __future__ import annotations

import http.client
import json
import math
import os
import threading
import time
from collections import OrderedDict
from pathlib import Path

FLASH = "qwen3.7-text-embedding-flash"
STANDARD = "qwen3.7-text-embedding"
# Beijing list prices, in billionths of one yuan per input token.
PRICES = {FLASH: 125, STANDARD: 500}
MAX_TOKENS = 131072
MAX_CALLS = 60
LIMIT = 1_000_000_000


def _save(path, rows):
    tmp = path.with_suffix(".tmp")
    with tmp.open("w", encoding="utf8") as out:
        json.dump(rows, out, ensure_ascii=False, indent=2)
        out.flush()
        os.fsync(out.fileno())
    tmp.replace(path)


def _post(key, body):
    if os.environ.get("VIDU_OFFLINE_TEST") == "1":
        raise ValueError("offline")
    conn = http.client.HTTPSConnection("dashscope.aliyuncs.com", timeout=4)
    try:
        conn.request("POST", "/api/v1/services/embeddings/text-embedding/text-embedding",
                     body, {"Authorization": "Bearer " + key, "Content-Type": "application/json"})
        res = conn.getresponse()
        if res.status != 200:
            raise ValueError("embedding request failed")
        return json.loads(res.read(4_000_000))
    finally:
        conn.close()


def _decode(obj, count):
    out = obj.get("output", obj)
    rows = out.get("embeddings", out.get("data")) if isinstance(out, dict) else out
    if not isinstance(rows, list) or len(rows) != count:
        raise ValueError("invalid batch")
    result = [None] * count
    for row in rows:
        i = row.get("text_index", row.get("index"))
        vec = row.get("embedding")
        if type(i) is not int or not 0 <= i < count or result[i] is not None:
            raise ValueError("invalid index")
        if not isinstance(vec, list) or len(vec) != 1024 or any(type(v) not in (float, int) for v in vec):
            raise ValueError("invalid vector")
        norm = math.hypot(*vec)
        if not norm or not math.isfinite(norm):
            raise ValueError("invalid norm")
        result[i] = tuple(v / norm for v in vec)
    return result


class QwenVectors:
    """A shared local ledger fails closed across sessions and process restarts."""
    def __init__(self, path, get_key, model=FLASH):
        self.path = Path(path)
        self.get_key = get_key
        self.model = model

    def __call__(self, texts):
        import fcntl  # macOS; unsupported platforms fall back to rules
        if not 1 <= len(texts) <= 20 or any(not t.strip() or len(t) > 700 for t in texts):
            raise ValueError("invalid inputs")
        price = PRICES[self.model]
        body = json.dumps(dict(model=self.model, input={"texts": texts}), ensure_ascii=False).encode()
        key = self.get_key()
        if not key:
            raise ValueError("missing key")
        self.path.parent.mkdir(parents=True, exist_ok=True)
        with self.path.with_suffix(".lock").open("a") as lock:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
            rows = json.loads(self.path.read_text()) if self.path.exists() else []
            reserve = price * MAX_TOKENS
            if (len(rows) >= MAX_CALLS or any(r["state"] != "ok" for r in rows)
                    or sum(r["reserve"] for r in rows) + reserve > LIMIT):
                raise ValueError("ledger closed")
            entry = dict(model=self.model, items=len(texts), reserve=reserve,
                         state="pending", at=time.strftime("%Y-%m-%d %H:%M:%S"))
            rows.append(entry)
            _save(self.path, rows)
            start = time.perf_counter()
            try:
                obj = _post(key, body)
                tokens = obj["usage"]["total_tokens"]
                if type(tokens) is not int or not 0 < tokens <= MAX_TOKENS:
                    raise ValueError("invalid usage")
                entry.update(tokens=tokens, cost=tokens * price)
                vectors = _decode(obj, len(texts))
                entry["state"] = "ok"
                return vectors
            except Exception:
                entry["state"] = "stop"
                raise
            finally:
                entry["ms"] = round((time.perf_counter() - start) * 1000, 2)
                _save(self.path, rows)


class VectorCache:
    """Bounded, nonblocking producer. Lock is never held during embedding."""
    def __init__(self, encode):
        self.encode = encode
        self.ready = OrderedDict()
        self.pending = {}
        self.lock = threading.Lock()
        self.worker = None
        self.closed = self.failed = False

    def submit(self, texts):
        with self.lock:
            if self.closed or self.failed:
                return
            for text in texts:
                if text in self.ready:
                    self.ready.move_to_end(text)
                elif len(self.pending) < 40:
                    self.pending[text] = None
            if self.pending and not self.worker:
                self.worker = threading.Thread(target=self._run, name="show-vectors", daemon=True)
                try:
                    self.worker.start()
                except RuntimeError:
                    self.failed = True
                    self.worker = None

    def _run(self):
        while True:
            with self.lock:
                if self.closed or not self.pending or self.failed:
                    self.worker = None
                    return
                batch = list(self.pending)[:20]
            try:
                pairs = dict(zip(batch, self.encode(batch), strict=True))
            except Exception:
                with self.lock:
                    self.failed = True
                    self.pending.clear()
                continue
            with self.lock:
                if not self.closed:
                    for text, vector in pairs.items():
                        self.pending.pop(text, None)
                        self.ready[text] = vector
                    while len(self.ready) > 256:
                        self.ready.popitem(last=False)

    def snapshot(self):
        with self.lock:
            return dict(self.ready), self.failed

    def close(self):
        with self.lock:
            self.closed = True
            self.ready.clear()
            self.pending.clear()
