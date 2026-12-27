"""Regression coverage for memory selection, cancellation, and real engine wiring."""
import json
import threading
import unittest

from test_live_pipeline_v01 import EngineTestBase, wait_until
from memory_replay import config, focus, replay, scene
from show_memory import ShowMemory, compose_messages


def text(memory, event, topic="演出准备"):
    messages, _, _ = compose_messages(memory, event, config(topic))
    return "\n".join(m["content"] for m in messages[1:])


def feed(memory, first, last):
    for i in range(first, last+1):
        memory.finish(i, *scene(i))


class SelectionTests(unittest.TestCase):
    def test_curated_view_limits_and_transient_prompt(self):
        self._curated_view_limits_and_transient_prompt("clues")

    def test_linked_curated_view_limits_and_transient_prompt(self):
        self._curated_view_limits_and_transient_prompt("linked")

    def _curated_view_limits_and_transient_prompt(self, mode):
        m = ShowMemory("A")
        feed(m, 1, 20)
        f = scene(41)[0]
        f["events"][0]["id"] = 10
        f["room"] = dict(mode="focus")
        a, prompt, refs = compose_messages(m, f, {})
        first = dict(id=11, t=9, speaker="来客", text="第一句补充",
                     status="pending", kind="paid", amount=808080)
        second = dict(first, id=12, t=10, text="第二句补充")
        f["room"] = dict(mode=mode, now=20, events=[second, first])
        c, clean, sources = compose_messages(m, f, {})
        self.assertEqual((a[:-1], prompt, refs), (c[:-1], clean, sources))
        self.assertTrue(c[-1]["content"].endswith(prompt))
        self.assertLess(str(c).index(first["text"]), str(c).index(second["text"]))
        self.assertNotIn("808080", str(c))
        m.finish(21, f, {}, "sent", "收到", prompt=clean)
        self.assertNotIn("句补充", str(m.export()) + str(m.history))
        for rows in ([first, second, dict(first, id=13)], [dict(first, id=10)],
                     [dict(first, status="failed")], [dict(first, status="selected")],
                     [dict(first, t=5)], [dict(first, t=21)], [dict(first, kind="voice")]):
            f["room"]["events"] = rows
            self.assertNotIn("句补充", text(m, f))

    def test_room_input_is_transient_and_cannot_replace_focus_or_leak_into_recall(self):
        m = ShowMemory("A")
        feed(m, 1, 20)
        f = scene(41)[0]
        f["events"][0]["id"] = 10
        f["room"] = dict(mode="focus")
        a, clean, refs = compose_messages(m, f, {})
        side = dict(id=11, t=9, speaker="店主", text="一滴水也不能沾",
                    status="pending", kind="paid", amount=808080)
        bad = [dict(side, id=12, text="越界", **change) for change in
               (dict(t=21), dict(t=5), dict(kind="voice"), dict(status="scheduled"), dict(t=True))]
        f["room"] = dict(mode="window", now=20, events=bad + [side, side, dict(side, id=10, text="越界")])
        b, prompt, brefs = compose_messages(m, f, {})
        self.assertEqual((a[:-1], clean, refs), (b[:-1], prompt, brefs))
        self.assertTrue(refs)
        self.assertEqual(str(b).count(side["text"]), 1)
        self.assertNotIn("808080", str(b))
        self.assertNotIn("越界", str(b))
        for kind in ("voice", "closing", "opening", "idle_topic"):
            self.assertNotIn(side["text"], str(compose_messages(m, dict(f, kind=kind), {})))
        m.finish(21, f, {}, "sent", "收到", prompt=prompt)
        self.assertNotIn(side["text"], str(m.export()) + str(m.history))

    def test_sixty_turns_against_old_window(self):
        mem, rows = replay()
        self.assertEqual(rows[-1]["seconds"], 1800)
        for i, source, clue in [(41, 1, "鼓手"), (51, 10, "红色长笛"), (60, 18, "晴天")]:
            case = rows[i-1]
            self.assertEqual(len(case["old"]["messages"]), 26)
            self.assertEqual(len(case["new"]["messages"]), 14)
            self.assertNotIn(clue, str(case["old"]["messages"]))
            self.assertIn(clue, str(case["new"]["messages"]))
            self.assertEqual(case["new"]["sources"][0]["source"], source)
            self.assertNotIn("蓝色手风琴", str(case["new"]["messages"]))
        self.assertNotIn("本场历史引文", str(mem.history))
        self.assertEqual(mem.export()["invalid"], [2])

    def test_generic_chatter_needs_a_return_cue_for_other_viewers(self):
        mem, rows = replay()
        self.assertFalse(rows[39]["new"]["sources"])
        self.assertIn("纸花", text(mem, focus("路过", "之前漏雨伞的事呢？")))

    def test_local_digest_preserves_a_late_correction(self):
        m = ShowMemory("A")
        m.finish(1, focus("小鹿", "前面很多寒暄。" * 20 + "更正一下，我负责灯光。"),
                 {}, "sent", "收到。")
        feed(m, 2, 9)
        self.assertTrue(m.settle_for_replay())
        self.assertEqual(m.export()["notes"][0]["viewer"], "更正一下，我负责灯光。")
        self.assertIn("负责灯光", text(m, focus("小鹿", "我要干什么来着？")))

    def test_closed_show_and_new_show(self):
        m, _ = replay(count=20)
        saved = m.export(close=True)
        m.finish(21, *scene(21))
        self.assertEqual(m.export(), saved)
        fresh = ShowMemory("B")
        self.assertNotIn("鼓手", text(fresh, scene(41)[0]))
        self.assertFalse(fresh.export()["events"])

    def test_only_inputs_survive_interruption_and_failure(self):
        m, _ = replay(count=30)
        for name, status, excluded in (("橙子", "interrupted", "唱完了"), ("文文", "failed", "大象")):
            v = text(m, focus(name, "前面办完了吗？"))
            self.assertIn(status, v)
            self.assertNotIn(excluded, v)
            self.assertNotIn(excluded, str(m.export()))
        self.assertIn("未证实履约", text(m, focus("橙子", "办完了吗？")))

    def test_identity_scope_before_and_after_window(self):
        m = ShowMemory("A")
        m.finish(1, focus("同名", "我有一只白猫叫雪糕", "a"), {}, "sent", "小雪糕好呀")
        for _ in range(2):
            self.assertNotIn("雪糕", text(m, focus("同名", "我养什么？", "b")))
            self.assertIn("雪糕", text(m, focus("新昵称", "我养什么？", "a")))
            feed(m, 2, 9)

    def test_pending_digest_does_not_block_or_undo_correction(self):
        started, release = threading.Event(), threading.Event()

        def delayed(messages):
            started.set()
            release.wait(10)
            return json.loads(messages[-1]["content"])

        m = ShowMemory("A", delayed)
        feed(m, 1, 8)
        self.assertTrue(started.wait(1))
        try:
            feed(m, 9, 18)
            self.assertIn("鼓手", text(m, scene(41)[0]))
            self.assertIn("红色长笛", text(m, scene(51)[0]))
            self.assertNotIn("蓝色手风琴", text(m, scene(51)[0]))
            self.assertFalse(release.is_set())
            self.assertEqual(m.batches[0]["state"], "busy_local")
        finally:
            release.set()
        self.assertTrue(m.settle_for_replay(1))
        self.assertNotIn(2, [x["id"] for x in m.export()["notes"]])
        self.assertNotIn("蓝色手风琴", text(m, scene(51)[0]))

    def test_failing_digest(self):
        def fail(_):
            raise TimeoutError()
        m, _ = replay(fail, 20)
        self.assertEqual(m.batches[0]["state"], "failed_local")
        self.assertIn("鼓手", text(m, scene(41)[0]))

    def test_reject_ungrounded_digest_and_duplicate(self):
        m, _ = replay(lambda _: [{"id": 1, "viewer": "她有乐队", "host": "忘了"}], 20)
        m.finish(1, focus("米粒", "改口"), {}, "sent", "替换")
        self.assertEqual(len(m.export()["events"]), 20)
        self.assertNotIn("她有乐队", text(m, scene(41)[0]))
        self.assertIn("鼓手", text(m, scene(41)[0]))

    def test_recall_uses_verified_excerpt(self):
        m, _ = replay(lambda _: [{"id": 1, "viewer": "最怕突然忘和弦", "host": "看鼓手"}], 20)
        self.assertEqual(m.batches[0]["accepted"], [1])
        refs = compose_messages(m, scene(41)[0], {})[2]
        self.assertEqual(refs[0]["host_quote"], "看鼓手")
        self.assertEqual(refs[0]["viewer_quote"], "最怕突然忘和弦")

    def test_voice_and_internal_fields_do_not_become_viewer_facts(self):
        m = ShowMemory("A")
        e = focus("米粒", "切换到茶馆")
        e.update(kind="voice", reason="内部权重 300")
        m.finish(1, e, {}, "sent", "好")
        feed(m, 2, 9)
        self.assertNotIn("茶馆", text(m, scene(41)[0]))
        self.assertNotIn("内部权重", str(m.export()))
        self.assertEqual(compose_messages(m, {"kind":"closing"}, {})[2], [])


class EngineMemoryTests(EngineTestBase):
    def test_curated_reference_reaches_fake_llm_without_triggering_a_song(self):
        self._curated_reference_reaches_fake_llm_without_triggering_a_song("clues")

    def test_linked_curated_reference_reaches_fake_llm_without_triggering_a_song(self):
        self._curated_reference_reaches_fake_llm_without_triggering_a_song("linked")

    def _curated_reference_reaches_fake_llm_without_triggering_a_song(self, mode):
        eng, _, llm, _, _ = self.make()
        sid = eng.start(request_id="start", client_id="page")["session_id"]
        f = focus("阿明", "我能报名吗？")
        f["events"][0]["id"] = 2
        f["room"] = dict(mode=mode, now=5, events=[
            dict(id=1, kind="normal", t=4, speaker="旁白", text="@阿明 记得报名唱歌", status="pending")])
        res = eng.turn(f, {}, session_id=sid, request_id="probe", turn_id="t")
        self.assertTrue(res["ok"], res)
        self.assertIn("记得报名唱歌", llm.calls[-1][-1]["content"])
        self.assertFalse(res.get("song_requested"))
        self.assertTrue(wait_until(lambda: eng.playback_state()["last"] is not None))
        self.assertNotIn("记得报名唱歌", str(eng._session.memory.export()))
        self.assertTrue(eng.stop("done", session_id=sid)["ended"])

    def test_room_reaches_live_model_without_becoming_an_answered_request(self):
        eng, _, llm, _, _ = self.make()
        sid = eng.start(request_id="start", client_id="page")["session_id"]
        f = focus("来客", "晴天呢？")
        f["events"][0]["id"] = 2
        f["room"] = dict(mode="window", now=5, events=[
            dict(id=1, kind="normal", t=4, speaker="店主", text="唱首歌", status="pending")])
        res = eng.turn(f, {}, session_id=sid, request_id="probe", turn_id="t")
        self.assertTrue(res["ok"], res)
        self.assertIn("唱首歌", llm.calls[-1][-1]["content"])
        self.assertFalse(res.get("song_requested"))
        self.assertTrue(wait_until(lambda: eng.playback_state()["last"] is not None))
        self.assertNotIn("唱首歌", str(eng._session.memory.export()))
        self.assertTrue(eng.stop("done", session_id=sid)["ended"])

    def test_both_playback_paths_and_archive(self):
        for streaming in (True, False):
            with self.subTest(streaming=streaming):
                eng, _, llm, _, root = self.make(streaming_tts=streaming)
                sid = eng.start(request_id="start", client_id="page")["session_id"]
                m = eng._session.memory
                feed(m, 1, 20)
                eng._session.turn_seq = 20
                res = eng.turn(scene(41)[0], config("深夜食堂"), session_id=sid,
                               request_id="probe", turn_id="t")
                self.assertTrue(res["ok"], res)
                self.assertIn("鼓手", llm.calls[-1][-1]["content"])
                self.assertTrue(wait_until(lambda: eng.playback_state()["last"] is not None))
                self.assertEqual(eng.playback_state()["last"]["status"], "sent")
                self.assertTrue(eng.stop("done", session_id=sid)["ended"])
                path = next((root/"rec"/"场次").glob("*/memory.json"))
                saved = json.loads(path.read_text())
                self.assertEqual(saved["show_id"], sid)
                self.assertEqual(saved["events"][-1]["host"], res["say"])
