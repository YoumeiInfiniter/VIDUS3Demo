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
    def test_name_change_preserves_separate_preference_inside_and_outside_window(self):
        m = ShowMemory("A")
        m.finish(1, focus("梨梨", "主播叫我小熊"), {}, "sent", "小熊你好")
        m.finish(2, focus("梨梨", "生日蛋糕要芒果味"), {}, "sent", "收到")
        correction = focus("梨梨", "更正，叫我小雄")
        before = text(m, correction)
        self.assertIn("芒果", before)
        self.assertNotIn("小熊", before)
        self.assertEqual(m.export()["invalid"], [])
        m.finish(3, correction, {}, "sent", "小雄你好")
        self.assertEqual(m.export()["invalid"], [1])
        feed(m, 4, 11)
        after = text(m, focus("梨梨", "我叫什么，蛋糕呢？"))
        self.assertIn("芒果", after)
        self.assertIn("小雄", after)
        self.assertNotIn("小熊", after)

    def test_unsupported_or_tied_correction_does_not_erase_latest_event(self):
        for correction in ("口误，周二", "更正，叫我小齐"):
            m = ShowMemory("A")
            for i, name in enumerate(("小周", "小许"), 1):
                m.finish(i, focus("暖暖", "叫我" + name), {}, "sent", "周二")
            m.finish(3, focus("暖暖", correction), {}, "sent", "收到")
            self.assertEqual(m.export()["invalid"], [])

    def test_instrument_correction_does_not_replace_unrelated_music_comment(self):
        m = ShowMemory("A")
        m.finish(1, *scene(2))
        m.finish(2, focus("小春", "主播的吉他弹得真好"), {}, "sent", "谢谢")
        m.finish(3, *scene(10))
        self.assertEqual(m.export()["invalid"], [1])

    def test_explicit_correction_cannot_cross_viewer_ids(self):
        m = ShowMemory("A")
        m.finish(1, focus("阿布", "叫我小王", "a"), {}, "sent", "好")
        m.finish(2, focus("阿布", "更正，叫我小李", "b"), {}, "sent", "好")
        self.assertEqual(m.export()["invalid"], [])
        self.assertIn("小王", text(m, focus("阿布", "叫我什么？", "a")))

    def test_question_specific_quotes_keep_source_speaker_and_digest(self):
        m = ShowMemory("A")
        viewer = "今天真的特别紧张。" * 15 + "我姐姐坐第三排。"
        host = "大家先别紧张，稳住。" * 12 + "今晚的暗号是橘子汽水。"
        m.finish(1, focus("米米", viewer), {}, "sent", host)
        feed(m, 2, 9)
        self.assertTrue(m.settle_for_replay())
        saved = m.export()["notes"]
        recent, refs = m.recall(focus("米米", "我姐姐坐哪，暗号是什么？"), {})
        self.assertEqual(len(recent), 12)
        self.assertEqual(len(refs), 1)
        self.assertEqual(refs[0]["viewer_quote"], "我姐姐坐第三排。")
        self.assertEqual(refs[0]["host_quote"], "今晚的暗号是橘子汽水。")
        self.assertEqual(saved, m.export()["notes"])

    def test_long_unpunctuated_quote_is_bounded_and_verbatim(self):
        m = ShowMemory("A")
        line = "等一下" * 45 + "今晚的抽奖口令是吃西瓜" + "哈哈" * 60
        m.finish(1, focus("小冰", "怎么参加"), {}, "sent", line)
        feed(m, 2, 9)
        _, refs = m.recall(focus("小冰", "刚才抽奖口令是什么？"), {})
        quote = refs[0]["host_quote"]
        self.assertIn("吃西瓜", quote)
        self.assertIn(quote, line)
        self.assertLessEqual(len(quote), 64)

    def test_viewer_changing_topic_or_voting_can_get_zero_quotes(self):
        m = ShowMemory("A")
        m.finish(1, focus("可可", "我家小猫叫柠檬"), {}, "sent", "欢迎柠檬")
        feed(m, 2, 8)
        for question in ("画面太暗，手机亮度怎么调？", "11111"):
            self.assertFalse(m.recall(focus("可可", question), {})[1])
        self.assertIn("柠檬", text(m, focus("可可", "我家小猫叫什么来着？")))

    def test_new_speaker_can_follow_a_unique_phrase_in_this_show_topic(self):
        m = ShowMemory("A")
        cfg = config("职场吐槽")
        m.finish(1, focus("小夏", "领导要去上海见大客户"), cfg, "sent", "游乐园也有业务")
        for i in range(2, 10):
            m.finish(i, focus("其他人", "摸鱼故事"), cfg, "sent", "继续讲")
        ask = focus("路人", "所以大客户是谁？")
        _, refs = m.recall(ask, cfg)
        self.assertEqual([(r["speaker"], r["source"]) for r in refs], [("小夏", 1)])
        self.assertFalse(m.recall(ask, config("深夜食堂"))[1])
        for q in ("所以游乐园在哪？", "那我有大客户吗？", "大客户"):
            self.assertFalse(m.recall(focus("路人", q), cfg)[1])

    def test_relay_skips_ambiguous_private_and_incomplete_sources(self):
        cfg = config("演出")
        ask = focus("路人", "所以红枫谷在哪？")
        for entries in ((("红枫谷开演", "interrupted"),), (("红枫谷是我的地址，别念", "sent"),),
                        (("红枫谷在北边", "sent"), ("红枫谷在南边", "sent"))):
            m = ShowMemory("A")
            for i, (line, status) in enumerate(entries, 1):
                m.finish(i, focus("观众" + str(i), line), cfg, status, "听到了")
            for i in range(3, 11):
                m.finish(i, focus("其他人", "等开场"), cfg, "sent", "快了")
            self.assertFalse(m.recall(ask, cfg)[1])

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
