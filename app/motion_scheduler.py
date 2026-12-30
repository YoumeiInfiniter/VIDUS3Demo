"""Per-session decisions for type-9 commands. A sent command is not a pose observation."""
from collections import deque
from dataclasses import dataclass
from itertools import count
import time


REPEAT_S = 4.0
IDLE_TTL_MS = 1500


def family(text):
    # Only known motions participate in matching. Don't turn arbitrary text into a new gesture.
    for name, cues in (
        ("cover", ("掩嘴", "掩住嘴", "掩嘴角")),
        ("wave", ("挥手", "挥挥手", "挥动")),
        ("heart", ("比心", "比个心")),
        ("nod", ("点头", "点一下头")),
        ("lean", ("前倾", "靠近镜头")),
        ("glance", ("偏头", "扫向一旁", "歪头")),
        ("shift", ("重心",)),
        ("settle", ("挺直腰背", "坐直", "重新坐好")),
    ):
        if any(cue in text for cue in cues):
            return name
    return "other"


@dataclass
class Motion:
    number: int
    source: str
    family: str
    turn: int | None
    created_ms: int | None
    previous: int | None = None
    gap: float | None = None
    sent_at: float | None = None


class MotionScheduler:
    def __init__(self, enabled):
        self.enabled = enabled
        self._numbers = count(1)
        self._sent = deque(maxlen=10)

    def request(self, source, text, turn=None, created_ms=None):
        return Motion(next(self._numbers), source, family(text), turn, created_ms)

    # check and commit run under the existing session send lock, including ws.send in between.
    def skip_reason(self, cue, now, *, busy):
        if not self.enabled or cue.source not in ("idle", "thinking"):
            return ""
        if cue.source == "idle":
            if busy:
                return "busy"
            if type(cue.created_ms) is not int or not -250 <= time.time()*1000 - cue.created_ms <= IDLE_TTL_MS:
                return "expired"
        if cue.family == "other":
            return ""
        for prior in reversed(self._sent):
            gap = now - prior.sent_at
            if gap >= REPEAT_S:
                break
            if prior.family == cue.family:
                cue.previous, cue.gap = prior.number, round(gap, 3)
                return "repeat"
        return ""

    def commit(self, cue, now):
        cue.sent_at = now
        self._sent.append(cue)
