"""Regression coverage for memory selection, cancellation, and real engine wiring."""
import json
import threading
import unittest
from unittest.mock import Mock, patch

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
    def test_natural_reply_uses_previous_spoken_question_only_for_chat(self):
        m = ShowMemory("train")
        cfg = config("周末出逃")
        trial = dict(cfg, naturalChat=True)
        next_event = focus("小雨", "外婆已经在出站口等我了")
        m.finish(1, focus("小雨", "还有一站"), cfg, "sent", "谁来接你？")
        for kind in ("normal", "merged", "voice", "paid", "opening", "closing", "idle_topic"):
            event = dict(next_event, kind=kind)
            base, prompt, refs = compose_messages(m, event, cfg)
            result, prompt2, refs2 = compose_messages(m, event, trial)
            self.assertEqual((base[1:], prompt, refs), (result[1:], prompt2, refs2))
            self.assertNotIn("【自然接话】", base[0]["content"])
            if kind in ("normal", "merged"):
                self.assertIn("上一轮你已经问过了", result[0]["content"])
                self.assertNotIn("推进节目/回主线", result[0]["content"])
            else:
                self.assertEqual(result, base)
        m.finish(2, next_event, cfg, "sent", "这趟车可太值了。")
        m.finish(3, next_event, cfg, "interrupted", "到哪儿了？")
        system = compose_messages(m, next_event, trial)[0][0]["content"]
        self.assertIn("【自然接话】", system)
        self.assertNotIn("上一轮你已经问过了", system)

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
        self.assertIn(side["text"], str(compose_messages(m, dict(f, kind="voice"), {})))
        for kind in ("closing", "opening", "idle_topic"):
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


class NamedVoiceRecallTests(unittest.TestCase):
    CFG = config("圣诞节选礼物")

    def _base(self, mode="rules"):
        m = ShowMemory("A")
        fn = Mock(side_effect=lambda texts: [(1.0, 0.0)] * len(texts))
        if mode in ("vector", "hybrid"):
            m.enable_vectors(mode, fn)
        m.finish(1, focus("米粒", "圣诞节你们准备怎么过呀？"), self.CFG, "sent", "我呀，抱着礼物清单过。")
        m.finish(2, focus("阿柚", "圣诞礼物最重要的是心意还是价格？"), self.CFG, "sent", "心意最重要。")
        m.finish(4, focus("老周", "我开花店的，今年圣诞花束订单已经排满了。"), self.CFG, "sent",
                 "谢谢老周捧场！花束订单都排满了。")
        m.finish(8, focus("老周", "说到学英语，我最近还想报个口语班，但一直没行动。"), self.CFG, "sent",
                 "谢谢老周捧场！口语班一直没行动。")
        for i in range(9, 14):
            m.finish(i, focus("路人甲", f"暖场话题{i}"), self.CFG, "sent", "好。")
        return m, fn

    @staticmethod
    def _voice(text):
        return dict(kind="voice", events=[dict(speaker="主人", text=text, viewer_id="")])

    def _finish_question(self, m):
        m.finish(14, self._voice("我这个老朱，他是干啥的。"), self.CFG, "sent",
                 "这个我还真不知道，老周没提过自己是干啥的。")

    def _settle(self, m):
        if m.vectors:
            self.assertTrue(wait_until(lambda: m.vectors.worker is None, 2.0, 0.01))

    def test_voice_public_history_and_control_boundaries(self):
        for mode in ("rules", "vector", "hybrid"):
            m, fn = self._base(mode)
            self._settle(m)
            before = fn.call_count
            for q in ("刚才谁的职业和圣诞节有关？", "谁说花束订单排满了？"):
                refs = m.recall(self._voice(q), self.CFG)[1]
                self.assertEqual([r["source"] for r in refs], [4])
                self.assertEqual(m.last_search["state"], "public_history")
            for q in ("老朱是干啥的？", "谁的手机号和花束订单有关？", "换话题，谁说花束订单排满了？"):
                self.assertEqual(m.recall(self._voice(q), self.CFG)[1], [])
            self.assertEqual(fn.call_count, before)
            self.assertFalse(m.recall(self._voice("谁说花束订单排满了？"), config("另一个话题"))[1])

    def test_voice_room_is_transient_private_and_control_isolated(self):
        m = ShowMemory("A")
        f = self._voice("刚才大家在聊什么？")
        f["events"][0]["id"] = 9
        side = dict(id=8, t=9, speaker="嘉宾", kind="paid", status="pending", text="鲜花订单爆满")
        for mode in ("window", "clues", "linked"):
            f["room"] = dict(now=10, mode=mode, events=[side, dict(side, id=7, text="别念我地址")])
            msgs, clean, _ = compose_messages(m, f, self.CFG)
            self.assertIn("鲜花订单爆满", str(msgs))
            self.assertNotIn("别念我地址", str(msgs))
            self.assertNotIn("鲜花订单爆满", clean)
            stop = dict(f, events=[dict(f["events"][0], text="停一下")])
            self.assertNotIn("鲜花订单爆满", str(compose_messages(m, stop, self.CFG)))
            private = dict(f, events=[dict(f["events"][0], text="老周的手机号是什么？")])
            self.assertNotIn("鲜花订单爆满", str(compose_messages(m, private, self.CFG)))
        m.finish(1, f, self.CFG, "sent", "大家在聊礼物。", prompt=clean)
        self.assertNotIn("刚才大家在聊什么", text(m, focus("观众甲", "你好")))
        self.assertNotIn("鲜花订单爆满", str(m.export()))

    def test_named_voice_correction_uses_local_self_description_all_modes(self):
        for mode in ("rules", "vector", "hybrid"):
            with self.subTest(mode=mode):
                m, fn = self._base(mode)
                self._finish_question(m)
                self.assertNotIn(14, m._documents)
                q = self._voice("老周，我说的是老周。")
                self._settle(m)
                before_calls = fn.call_count
                recent, refs = m.recall(q, self.CFG)
                self.assertEqual(len(refs), 1)
                self.assertEqual(refs[0]["source"], 4)
                self.assertIn("开花店", refs[0]["viewer_quote"])
                self.assertEqual(m.last_search["state"], "named")
                self.assertEqual(m.last_search["reason"], "named_self_description")
                self.assertEqual(m.last_search["source"], "local_named")
                self.assertTrue(m.last_search["carried"])
                self.assertEqual(fn.call_count, before_calls, "named recall must not call vectors")
                self.assertTrue("这个我还真不知道" in str(recent), "voice turn remains recent context")
                self.assertNotIn(14, m._documents, "voice turn is not uploaded as a vector document")

    def test_unknown_nickname_skips_and_prompt_allows_only_evidence_based_named_answer(self):
        m, fn = self._base("hybrid")
        q = self._voice("我这个老朱，他是干啥的。")
        self._settle(m)
        before_calls = fn.call_count
        messages, _, refs = compose_messages(m, q, self.CFG)
        self.assertEqual(refs, [])
        self.assertEqual(m.last_search["state"], "skip")
        self.assertEqual(m.last_search["reason"], "voice_no_named")
        self.assertEqual(m.last_search["source"], "local_named")
        self.assertEqual(fn.call_count, before_calls)
        self.assertIn("没有依据就直说没找到", messages[0]["content"])
        self.assertIn("不要凭近音", messages[0]["content"])
        self.assertIn("主人语音若明确点名", messages[-1]["content"])
        self.assertNotIn("开花店", "\n".join(x["content"] for x in messages[1:]))

    def test_named_recall_filters_private_withdrawn_correction_recent_and_ambiguous(self):
        # 隐私
        m = ShowMemory("A")
        m.finish(1, focus("老周", "我开花店的，别念我地址"), self.CFG, "sent", "好")
        for i in range(2, 8):
            m.finish(i, focus("路人甲", f"暖场{i}"), self.CFG, "sent", "好")
        refs = m.recall(self._voice("老周是干啥的？"), self.CFG)[1]
        self.assertFalse(refs)
        self.assertEqual(m.last_search["reason"], "named_no_evidence")
        # 更正/撤回：原句失效，更正句本身不作为点名证据
        m = ShowMemory("A")
        m.finish(1, focus("老周", "我开花店的"), self.CFG, "sent", "好")
        for i in range(2, 8):
            m.finish(i, focus("路人甲", f"暖场{i}"), self.CFG, "sent", "好")
        m.finish(8, focus("老周", "更正，我不是开花店的"), self.CFG, "sent", "收到")
        self.assertIn(1, m._invalid)
        refs = m.recall(self._voice("老周是干啥的？"), self.CFG)[1]
        self.assertFalse(refs)
        self.assertEqual(m.last_search["reason"], "named_no_evidence")
        # 近期重复：在最近六轮里的原话不重复作为历史引文
        m = ShowMemory("A")
        for i in range(1, 7):
            m.finish(i, focus("路人甲", f"暖场{i}"), self.CFG, "sent", "好")
        m.finish(7, focus("老周", "我开花店的"), self.CFG, "sent", "好")
        refs = m.recall(self._voice("老周是干啥的？"), self.CFG)[1]
        self.assertFalse(refs)
        self.assertEqual(m.last_search["reason"], "named_no_evidence")
        self.assertIn("开花店", text(m, self._voice("老周是干啥的？")))
        # 同名不同稳定 ID：不能当作唯一昵称召回
        m = ShowMemory("A")
        m.finish(1, focus("老周", "我开花店的", "a"), self.CFG, "sent", "好")
        m.finish(2, focus("老周", "我补轮胎的", "b"), self.CFG, "sent", "好")
        for i in range(3, 9):
            m.finish(i, focus("路人甲", f"暖场{i}"), self.CFG, "sent", "好")
        refs = m.recall(self._voice("老周是干啥的？"), self.CFG)[1]
        self.assertFalse(refs)
        self.assertEqual(m.last_search["reason"], "named_ambiguous")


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
                from session_review import detail
                t = detail(path.parent.parent, path.parent.name)["turns"][-1]
                self.assertEqual(t["n"], 21)
                self.assertTrue(t["written"])
                self.assertIn("鼓手", str(t["refs"]))
                self.assertEqual(t["context"]["recent"], [15, 16, 17, 18, 19, 20])

    def test_named_voice_memory_reaches_prompt_and_logs_source_without_vector_call(self):
        eng, _, llm, _, root = self.make()
        with patch("live_pipeline.QwenVectors", return_value=lambda texts: [(1.0, 0.0)] * len(texts)):
            sid = eng.start(request_id="start", client_id="page",
                            show_config={"memoryMode": "hybrid", "themeTitle": "圣诞节选礼物"})["session_id"]
        cfg = config("圣诞节选礼物")
        m = eng._session.memory
        for i, speaker, line in [
                (1, "米粒", "圣诞节你们准备怎么过呀？"), (2, "阿柚", "圣诞礼物最重要的是心意还是价格？"),
                (4, "老周", "我开花店的，今年圣诞花束订单已经排满了。"),
                (8, "老周", "说到学英语，我最近还想报个口语班，但一直没行动。")]:
            m.finish(i, focus(speaker, line), cfg, "sent", "好。")
        for i in range(9, 14):
            m.finish(i, focus("路人甲", f"暖场话题{i}"), cfg, "sent", "好。")
        m.finish(14, dict(kind="voice", events=[{"speaker": "主人", "text": "我这个老朱，他是干啥的。", "viewer_id": ""}]),
                 cfg, "sent", "这个我还真不知道。")
        eng._session.turn_seq = 14
        q = dict(kind="voice", events=[{"speaker": "主人", "text": "老周，我说的是老周。", "viewer_id": ""}])
        res = eng.turn(q, cfg, session_id=sid, request_id="probe", turn_id="t-voice-named")
        self.assertTrue(res["ok"], res)
        self.assertEqual(res["memory_report"]["state"], "named")
        self.assertEqual(res["memory_report"]["sources"], [4])
        self.assertEqual(res["memory_report"]["source"], "local_named")
        self.assertIn("开花店", llm.calls[-1][-1]["content"])
        self.assertTrue(wait_until(lambda: eng.playback_state()["last"] is not None))
        log_txt = (root / "rec" / "live_mvp.jsonl").read_text(encoding="utf-8")
        self.assertIn('"event": "memory_search"', log_txt)
        self.assertIn('"state": "named"', log_txt)
        self.assertIn('"source": "local_named"', log_txt)
        self.assertTrue(eng.stop("done", session_id=sid)["ended"])
