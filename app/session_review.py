"""Local review of finalised show archives. No vendor clients or raw log downloads."""
from __future__ import annotations

from contextlib import contextmanager
import json
import math
import os
import re
import tempfile
import threading
from collections import defaultdict
from datetime import datetime
from pathlib import Path

from show_prompt import PRIVATE, _room_rows

_NAME = re.compile(r"[0-9]{14}-[a-zA-Z0-9_-]{1,128}")
_SECRET = re.compile(r"(?i)(?:bearer\s+|sk-|(?:api[_ -]?key|token|password|authorization|secret)\s*[:=]|https?://\S+\?).*")
_STATUSES = {"未评价", "表现好", "有问题", "待复测"}
_TAGS = {"未分类", "弹幕筛选", "记忆", "台词", "动作", "语音", "延迟", "调度", "其他"}
_LOCK = threading.Lock()


@contextmanager
def _locked(folder):
    # Both a standalone reviewer and the console can have this archive open.
    with _LOCK:
        if os.name != "posix":
            yield
            return
        import fcntl
        fd = os.open(folder, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
        try:
            fcntl.flock(fd, fcntl.LOCK_EX)
            yield
        finally:
            os.close(fd)


def _text(value, limit=500):
    if not isinstance(value, str):
        return ""
    return _SECRET.sub("［已隐藏］", value[:limit])


def _num(x):
    return x if type(x) in (int, float) and 0 <= x <= 1e12 and math.isfinite(x) else None


def _offset(value):
    # A lead action can be sent before the segment's first audio packet.
    return value if type(value) in (float, int) and _num(abs(value)) is not None else None


def _seq(x):
    return x if type(x) is int and 0 < x < 10**12 else None


def _seqs(items):
    return [x for x in _list(items) if _seq(x)]


def _list(x):
    return x if isinstance(x, list) else []


def _dict(x):
    return x if isinstance(x, dict) else {}


def _lines(rows):
    return [dict(speaker=_text(r.get("speaker"), 80), text=_text(r.get("text"), 2000))
            for r in _list(rows)[:12] if isinstance(r, dict)]


def _reference(ref):
    return dict(source=_seq(ref.get("source")), reason=_text(ref.get("reason"), 64),
                speaker=_text(ref.get("speaker"), 80), viewer=_text(ref.get("viewer_quote"), 80),
                host=_text(ref.get("host_quote"), 64), delivery=_text(ref.get("delivery"), 24))


def _side(key, seconds, speaker, text, keep):
    item = dict(id=_seq(key), t=_num(seconds))
    if keep and not PRIVATE.search(str(speaker) + str(text)):
        item.update(speaker=_text(speaker, 40), text=_text(text, 200))
    return item


def context_event(ctx, messages, refs, recent_ids):
    """Only record the decision inputs. Never log system prompts, IDs of viewers or weights."""
    focus = ctx.focus
    room = _dict(focus.get("room"))
    sample = _dict(focus.get("review"))
    keep = sample.get("record") is True
    used = [_side(key, t, name, line, keep) for t, key, name, line in _room_rows(focus)]
    picks = {p["id"]: _text(p.get("why"), 48) for p in _list(sample.get("picks"))[:2]
             if isinstance(p, dict) and _seq(p.get("id"))}
    for item in used:
        if item["id"] in picks:
            item["why"] = picks[item["id"]]
    ignored = []
    selected = {e["id"] for e in used}
    primary = [_seq(e.get("id")) for e in _list(focus.get("events"))[:12] if isinstance(e, dict)]
    if keep:
        for row in _list(sample.get("nearby"))[-60:]:
            if isinstance(row, dict) and _seq(row.get("id")) and row["id"] not in selected and row["id"] not in primary:
                ignored.append(_side(row["id"], row.get("t"), row.get("speaker"), row.get("text"), True))
    transition = _dict(focus.get("theme_transition"))
    recent_count = (len(messages) - 2) // 2
    return dict(event="turn_context", session_id=ctx.session.session_id, turn_id=ctx.turn_id,
                turn=ctx.seq_no, kind=focus.get("kind", "normal"), topic=_text(ctx.config.get("themeTitle"), 160),
                previous=_text(transition.get("from"), 160), primary_ids=[n for n in primary if n],
                room_mode=_text(room.get("mode"), 12), nearby=_num(sample.get("total")),
                used=used, omitted=ignored, record=keep, blocked=sample.get("blocked") is True,
                recent=_seqs(recent_ids) if recent_count else [], recent_count=recent_count,
                refs=[_reference(r) for r in refs[:2]],
                chars=sum(len(m.get("content", "")) for m in messages),
                search={k: _text(ctx.session.memory.last_search.get(k), 48)
                        for k in ("mode", "state", "reason", "source")})


def _read(path, limit=8_000_000):
    if path.is_symlink() or not path.is_file() or path.stat().st_size > limit:
        raise ValueError("unreadable file")
    obj = json.loads(path.read_text(encoding="utf-8"))
    if not isinstance(obj, dict):
        raise ValueError("invalid document")
    return obj


def _folders(root):
    if root.is_symlink() or not root.is_dir():
        return []
    return sorted((f for f in root.iterdir() if _NAME.fullmatch(f.name)
                   and not f.is_symlink() and f.is_dir()), reverse=True)


def _meta(folder):
    data = _read(folder / "session.json", 512_000)
    if data.get("session_id") != folder.name[15:]:
        raise ValueError("wrong session")
    cfg = _dict(data.get("show_config"))
    return dict(key=folder.name, start=_text(data.get("start_ts"), 24),
                title=_text(cfg.get("themeTitle"), 120), mode=_text(cfg.get("memoryMode"), 16),
                count=_num(data.get("turns")), seconds=_num(data.get("billed_seconds")),
                credits=_num(data.get("credits_cost")), ended=data.get("ended") is True,
                stop=_text(data.get("stop_reason"), 80), status=_text(data.get("status"), 32))


def catalog(root):
    shows, skipped = [], 0
    for folder in _folders(root):
        try:
            shows.append(_meta(folder))
        except (ValueError, OSError, RecursionError):
            skipped += 1
    return {"shows": shows, "skipped": skipped}


def _folder(root, key):
    if not isinstance(key, str) or not _NAME.fullmatch(key) or root.is_symlink():
        raise ValueError("bad archive name")
    folder = root / key
    if folder.is_symlink() or not folder.is_dir():
        raise ValueError("unknown archive")
    return folder


def _events(folder, warnings):
    path = folder / "events.jsonl"
    try:
        if path.is_symlink() or not path.is_file() or path.stat().st_size > 64_000_000:
            raise ValueError("log unavailable")
        with path.open("rb") as f:
            bad = 0
            for line in f:
                try:
                    row = json.loads(line)
                    if (not isinstance(row, dict) or row.get("session_id") != folder.name[15:]
                            or not isinstance(row.get("event"), str)):
                        raise ValueError("unbound event")
                    yield row
                except (ValueError, RecursionError):
                    bad += 1
            if bad:
                warnings.append(f"已忽略 {bad} 条损坏或跨场的事件。")
    except (ValueError, OSError):
        warnings.append("事件文件缺失或不可读，无法核对发送与耗时。")


def _annotations(folder):
    path = folder / "review.json"
    if not path.exists() and not path.is_symlink():
        return {}
    data = _read(path)
    if data.get("show") != folder.name or not isinstance(data.get("notes"), dict):
        raise ValueError("invalid notes")
    notes = {}
    for key, note in data["notes"].items():
        if (not key.isdecimal() or not isinstance(note, dict) or note.get("status") not in _STATUSES
                or note.get("tag") not in _TAGS or not _seq(note.get("version"))
                or not isinstance(note.get("text"), str)):
            raise ValueError("invalid note")
        notes[key] = dict(status=note["status"], tag=note["tag"], version=note["version"],
                          text=note["text"][:2000], updated=_text(note.get("updated"), 24))
    return notes


def save_note(root, body):
    """Per-turn optimistic locking. Only replace the review sidecar, never the source files."""
    body = _dict(body)
    key, n = body.get("show"), _seq(body.get("n"))
    status, tag, text = body.get("status"), body.get("tag"), body.get("text")
    if (not n or status not in _STATUSES or tag not in _TAGS or not isinstance(text, str)
            or len(text) > 2000 or type(body.get("version")) is not int):
        raise ValueError("bad note")
    folder = _folder(root, key)
    with _locked(folder):
        view = detail(root, key)
        if not any(t["n"] == n for t in view["turns"]):
            raise ValueError("unknown turn")
        notes = _annotations(folder)
        previous = notes.get(str(n), {}).get("version", 0)
        if previous != body["version"]:
            return None
        note = dict(status=status, tag=tag, text=text, version=previous+1,
                    updated=datetime.now().isoformat(timespec="seconds"))
        notes[str(n)] = note
        raw = json.dumps(dict(show=key, notes=notes), ensure_ascii=False).encode("utf-8")
        if len(raw) > 8_000_000:
            raise ValueError("notes too large")
        fd, name = tempfile.mkstemp(dir=folder, prefix=".review-")
        try:
            with os.fdopen(fd, "wb") as f:
                f.write(raw)
                f.flush()
                os.fsync(f.fileno())
            os.replace(name, folder / "review.json")
        finally:
            Path(name).unlink(missing_ok=True)
    return note


def _room(items, keep):
    return [_side(r.get("id"), r.get("t"), r.get("speaker"), r.get("text"), keep and bool(r.get("text")))
            | {"why": _text(r.get("why"), 48)}
            for r in _list(items)[:60] if isinstance(r, dict)]


def _context(c):
    if not c:
        return None
    return dict(mode=_text(c.get("room_mode"), 12), nearby=_num(c.get("nearby")),
                selected=_room(c.get("used"), c.get("record") is True),
                omitted=_room(c.get("omitted"), True) if c.get("record") is True else [],
                record=c.get("record") is True,
                blocked=c.get("blocked") is True, chars=_num(c.get("chars")), recent=_seqs(c.get("recent")),
                count=_num(c.get("recent_count")), previous=_text(c.get("previous"), 160),
                primary=_seqs(c.get("primary_ids")))


def _turn(n, mem, rows, search, notes, invalid, inferred):
    by_type = {r["event"]: r for r in rows}
    c, t, end = (by_type.get(name, {}) for name in ("turn_context", "turn", "playback_end"))
    search = _dict(c.get("search")) or search
    frames = by_type.get("viewer_frames", {})
    pacing = _dict(end.get("pacing"))
    waits = [_num(_dict(s).get("starve_wait_s")) for s in _list(pacing.get("segments"))[1:]]
    wait = max((v for v in waits if v is not None), default=None)
    tone = _dict(next(iter(_list(t.get("tone_plan"))), {}))
    times = _dict(t.get("timings"))
    report = _dict(end.get("action_report")) or _dict(t.get("action_report"))
    second = _dict(report.get("second"))
    outcome = end.get("playback_status") or mem.get("status")
    errors = sorted({r["event"] for r in rows if re.fullmatch(r"[a-z0-9_]{1,60}_(error|failed|timeout)", r["event"])})
    if not outcome:
        outcome = "failed" if errors else "unknown"
    refs = []
    for r in _list(c.get("refs"))[:2]:
        if isinstance(r, dict) and _seq(r.get("source")):
            refs.append({k:_text(r.get(k), 100) for k in ("speaker","viewer","host","reason","delivery")}
                        | {"source":r["source"]})
    if not refs:
        refs = [dict(source=i) for i in _seqs(by_type.get("memory_recall", {}).get("sources"))]
    return dict(n=n, kind=_text(c.get("kind") or t.get("kind") or mem.get("kind"), 24),
                time=_text(c.get("ts") or t.get("ts"), 24), topic=_text(mem.get("topic") or c.get("topic"), 160),
                stage=_text(mem.get("stage"), 120), inputs=_lines(mem.get("inputs")), hasInput="inputs" in mem,
                status=_text(outcome, 40), errors=errors, written=end.get("history_written") if type(end.get("history_written")) is bool else None,
                say=_text(t.get("say") or mem.get("host"), 4000), invalid=n in invalid,
                replaces=_seqs(mem.get("replaces")), request=_text(mem.get("request"), 60),
                note=_text(notes.get(n, {}).get("viewer"), 100), inferred=inferred,
                context=_context(c), refs=refs, search={k:_text(search.get(k), 50) for k in ("mode","state","reason","source")},
                action=_text(t.get("action")), source=_text(t.get("action_source"), 80),
                motion=_text(report.get("status"), 40), offset=_offset(report.get("offset_ms")),
                second=_text(second.get("motion")), secondStatus=_text(second.get("status"), 40),
                secondReason=_text(second.get("reason"), 64), secondOffset=_offset(second.get("offset_ms")),
                decision=_text(t.get("action_decision"), 48),
                emotion=_text(t.get("emotion"), 40),
                audio=_num(end.get("original_audio_s", t.get("audio_duration_s"))),
                sentMs=_num(end.get("sent_ms")), elapsed=_num(end.get("elapsed_s")),
                playback=dict(reserve=_num(pacing.get("reserve_target_ms")), write=_num(pacing.get("max_write_s")),
                              reserveMode=_text(pacing.get("reserve_mode"), 12),
                              writeLead=_offset(pacing.get("write_lead_ms")),
                              lead=_offset(pacing.get("last_lead_ms")),
                              presentation=_num(frames.get("presentation_ms")), callbackLag=_num(frames.get("callback_lag_ms")),
                              receiveGap=_num(frames.get("receive_gap_ms")),
                              tcpRequested=frames.get("tcp_requested") if type(frames.get("tcp_requested")) is bool else None,
                              packetGap=_num(pacing.get("max_gap_s")), wait=wait,
                              count=_num(frames.get("callbacks")), frameGap=_num(frames.get("max_ms")),
                              gaps=_num(frames.get("gaps")), segments=_num(t.get("segments")),
                              tone=_text(tone.get("tone"), 20), method=_text(tone.get("mode"), 16),
                              tempo=[_num(r.get("factor")) for r in rows if r["event"] == "tts_tempo"][:8]),
                timings={k:_num(times.get(k)) for k in ("llm_s","tts_s","tts_first_s","total_to_play_s")})


def detail(root, key):
    folder = _folder(root, key)
    meta = _meta(folder)
    sid = key[15:]
    warnings, memory = [], {}
    try:
        memory = _read(folder / "memory.json")
        if memory.get("show_id") != sid:
            raise ValueError("wrong session")
    except (OSError, ValueError, RecursionError):
        memory = {}
        warnings.append("本场缺少可核对的记忆文件。")
    mem = {m["id"]:m for m in _list(memory.get("events")) if isinstance(m, dict) and _seq(m.get("id"))}
    notes = {m["id"]:m for m in _list(memory.get("notes")) if isinstance(m, dict) and _seq(m.get("id"))}
    invalid = set(_seqs(memory.get("invalid")))
    grouped, search, binding, generated = defaultdict(list), {}, {}, []
    motions = []
    seen, other = set(), 0
    for r in _events(folder, warnings):
        kind = r["event"]
        if kind == "motion_decision":
            if _seq(r.get("number")) and _num(r.get("elapsed_s")) is not None:
                motions.append(dict(number=r["number"], seconds=r["elapsed_s"],
                                    source=_text(r.get("source"), 20), family=_text(r.get("family"), 24),
                                    turn=_seq(r.get("turn")), coordinated=r.get("coordinated") is True,
                                    status=_text(r.get("status"), 16), reason=_text(r.get("reason"), 32),
                                    previous=_seq(r.get("previous")), gap=_num(r.get("gap"))))
            continue
        if kind == "memory_search" and _seq(r.get("turn")):
            search[r["turn"]] = r
        turn_id = r.get("target_turn_id") if kind == "interrupt" else r.get("turn_id")
        if not isinstance(turn_id, str) or not turn_id:
            if kind.endswith(("_failed","_error","_timeout")):
                other += 1
            continue
        grouped[turn_id].append(r)
        if kind in ("turn_context", "context_archive_failed") and _seq(r.get("turn")):
            binding[turn_id] = r["turn"]
        if kind == "turn" and turn_id not in seen:
            generated.append(turn_id)
            seen.add(turn_id)
    if other:
        warnings.append(f"另有 {other} 条未关联回合的异常事件。")
    # Old logs have no explicit bridge from turn_id to memory.id. Only align a complete,
    # ordered, corroborated set. Never slide later rows over a failed or missing turn.
    old = not binding and bool(generated)
    if old and mem:
        aligned = (len(generated) == len(mem) == meta["count"] and
                   sorted(mem) == list(range(1,len(mem)+1)))
        for i, tid in enumerate(generated, 1):
            if not aligned:
                break
            items = {r["event"]:r for r in grouped[tid]}
            t, m = items["turn"], mem[i]
            aligned = (t.get("kind") == m.get("kind")
                       and items.get("playback_end",{}).get("playback_status") == m.get("status")
                       and (m.get("status") != "sent" or m.get("host") == t.get("say")))
        if aligned:
            binding.update({tid:i for i,tid in enumerate(generated,1)})
        else:
            warnings.append("旧场次的输入与输出无法逐轮对齐，已分开显示。")
    if old:
        warnings.append("旧版未记录现场候选和完整上下文。旧输入仅在全场顺序、类型、发送结果及已发台词一致时关联。")
    by_seq = {n:grouped[tid] for tid,n in binding.items()}
    numbers = set(mem) | set(by_seq) | set(search)
    extra = max(numbers, default=0)
    for tid, rows in grouped.items():
        if tid not in binding and any(r["event"] in ("turn","playback_end","turn_error","turn_timeout","llm_error") for r in rows):
            extra += 1
            by_seq[extra] = rows
            numbers.add(extra)
    turns = [_turn(n, mem.get(n, {}), by_seq.get(n, []), search.get(n, {}), notes, invalid,
                   old and n in by_seq and n in mem) for n in sorted(numbers)]
    if meta["count"] != len(generated):
        warnings.append("已归档的生成事件数量与场次摘要不一致。")
    try:
        feedback = _annotations(folder)
    except (ValueError, OSError, RecursionError, TypeError):
        feedback = {}
        warnings.append("批注文件损坏，已停止覆盖，请保留原文件。")
    motions.sort(key=lambda x: (x["seconds"], x["number"]))
    return dict(meta=meta, turns=turns, feedback=feedback, warnings=warnings, motions=motions)
