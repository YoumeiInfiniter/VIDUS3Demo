"""No provider or real credentials. Exercise both retrieval and the live turn seam."""
import json
import tempfile
import threading
import unittest
from pathlib import Path
from unittest.mock import Mock, patch

from test_live_pipeline_v01 import EngineTestBase, wait_until
from live_pipeline import LiveError
from memory_replay import config, focus
from show_memory import ShowMemory
from show_vectors import FLASH, MAX_CALLS, QwenVectors, VectorCache, _decode

CFG = config("夜聊")
OLD = focus("星星", "刚才台上音箱突然播了我的导航", "a")
NEW = focus("北北", "所以那位听众怎么把指路的声音放出来了", "b")


def seed(memory):
    memory.finish(1, OLD, CFG, "sent", "这歌就叫前方请掉头。")
    for i in range(2, 8):
        memory.finish(i, focus("观众", "加油"), CFG, "sent", "好。")


def wait_cache(memory):
    assert wait_until(lambda: memory.vectors.worker is None)


def fake(texts):
    return [(1., 0.) if "更正" not in t else (0., 1.) for t in texts]


class VectorTests(unittest.TestCase):
    def test_two_provider_formats_and_invalid_rows(self):
        a = dict(index=1, embedding=[1.] * 1024)
        b = dict(text_index=0, embedding=[-1.] * 1024)
        self.assertLess(_decode({"output": {"embeddings": [a, b]}}, 2)[0][0], 0)
        for rows in ([a, a], [a], [a, dict(b, embedding=[0]*1024)],
                     [a, dict(b, embedding=[float("nan")]*1024)], [a, dict(b, embedding=[1])]):
            with self.assertRaises(ValueError):
                _decode({"output": {"embeddings": rows}}, 2)

    def test_ledger_reserved_before_io_stops_on_uncertainty(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp)/"budget.json"
            def fail(*_):
                self.assertEqual(json.loads(path.read_text())[0]["state"], "pending")
                raise TimeoutError
            with patch("show_vectors._post", side_effect=fail) as post:
                with self.assertRaises(TimeoutError):
                    QwenVectors(path, lambda: "fake")(["弹幕"])
                with self.assertRaises(ValueError):
                    QwenVectors(path, lambda: "fake")(["再来"])
                self.assertEqual(post.call_count, 1)
                self.assertNotIn("弹幕", path.read_text())

    def test_budget_and_usage_survive_restart(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp)/"budget.json"
            obj = dict(usage=dict(total_tokens=7), output=dict(embeddings=[dict(index=0, embedding=[1]*1024)]))
            with patch("show_vectors._post", return_value=obj) as post:
                QwenVectors(path, lambda: "fake")(["加油"])
                entry = json.loads(path.read_text())[0]
                self.assertEqual((entry["model"], entry["cost"]), (FLASH, 875))
                for rows in ([entry]*MAX_CALLS, [dict(entry, reserve=999999999)]):
                    path.write_text(json.dumps(rows))
                    with self.assertRaises(ValueError):
                        QwenVectors(path, lambda: "fake")(["再来"])
                self.assertEqual(post.call_count, 1)

    def test_default_no_io_and_batch_dedup(self):
        m = ShowMemory("A")
        fn = Mock(side_effect=fake)
        m.enable_vectors("rules", fn)
        seed(m)
        m.prepare(["方才那是什么声音"])
        fn.assert_not_called()
        cache = VectorCache(fn)
        cache.submit(["同一句"]*5)
        self.assertTrue(wait_until(lambda: cache.worker is None))
        cache.submit(["同一句"])
        fn.assert_called_once_with(["同一句"])

    def test_late_and_failed_vectors_fall_back_without_waiting(self):
        gate = threading.Event()
        def delayed(_):
            gate.wait(3)
            raise TimeoutError
        m = ShowMemory("A")
        m.enable_vectors("hybrid", delayed)
        seed(m)
        q = focus("星星", "还记得我放的导航吗", "a")
        m.prepare([q["events"][0]["text"]])
        self.assertEqual(m.recall(q, CFG)[1][0]["source"], 1)
        self.assertEqual(m.last_search["state"], "cold")
        gate.set()
        wait_cache(m)
        self.assertEqual(m.recall(q, CFG)[1][0]["source"], 1)
        self.assertEqual(m.last_search["state"], "failed")

    def test_correction_while_request_in_flight_and_close(self):
        for close in [True, False]:
            gate = threading.Event()
            m = ShowMemory("A")
            m.enable_vectors("vector", lambda ts: (gate.wait(3), fake(ts))[1])
            seed(m)
            m.prepare([NEW["events"][0]["text"]])
            m.finish(8, focus("星星", "更正，台上音箱播的是天气预报", "a"), CFG, "sent", "知道了")
            self.assertEqual(m.export(close=close)["invalid"], [1])
            gate.set()
            wait_cache(m)
            self.assertFalse(m.recall(NEW, CFG)[1])
            if close:
                self.assertFalse(m.vectors.snapshot()[0])

    def test_private_unfinished_and_voice_excluded(self):
        fn = Mock(side_effect=fake)
        m = ShowMemory("A")
        m.enable_vectors("hybrid", fn)
        for i, (kind, status, msg) in enumerate([
                ("voice", "sent", "这是场控"), ("normal", "failed", "未成功"),
                ("paid", "interrupted", "没说完"), ("normal", "sent", "别念我的地址")]):
            m.finish(i, dict(focus("小星", msg), kind=kind), CFG, status, "台词")
        m.prepare(["别念我的地址好吗", "口误更正，我说了什么"])
        fn.assert_not_called()

    def test_scope_topic_and_identity(self):
        m = ShowMemory("A")
        m.enable_vectors("hybrid", fake)
        seed(m)
        q = NEW["events"][0]["text"]
        m.prepare([q, "我上台的时候放的什么呀"])
        wait_cache(m)
        self.assertEqual(m.recall(NEW, CFG)[1][0]["source"], 1)
        for f, cfg in [(focus("星星", q, "other"), CFG), (NEW, config("点歌")),
                       (focus("路人", "我上台的时候放的什么呀", "other"), CFG)]:
            self.assertFalse(m.recall(f, cfg)[1])
        fresh = ShowMemory("B")
        fresh.enable_vectors("hybrid", fake)
        self.assertFalse(fresh.recall(NEW, CFG)[1])

    def test_near_tie_abstains_and_incomplete_pool_falls_back(self):
        m = ShowMemory("A")
        m.enable_vectors("hybrid", fake)
        m.finish(0, focus("路人", "听众席有个手机响了"), CFG, "sent", "听见了。")
        seed(m)
        m.prepare([NEW["events"][0]["text"]])
        wait_cache(m)
        self.assertFalse(m.recall(NEW, CFG)[1])
        self.assertEqual(m.last_search["gap"], 0.)
        m.vectors.ready.pop(m._documents[0])
        self.assertFalse(m.recall(NEW, CFG)[1])
        self.assertEqual(m.last_search["state"], "incomplete")
        m.prepare([NEW["events"][0]["text"]])
        wait_cache(m)
        m.recall(NEW, CFG)
        self.assertEqual(m.last_search["state"], "ready")


class EngineVectorTests(EngineTestBase):
    def test_bound_preview_changes_real_prompt_without_writing_history(self):
        eng, _, llm, _, _ = self.make()
        with patch("live_pipeline.QwenVectors", return_value=fake):
            sid = eng.start(request_id="start", client_id="page", show_config={"memoryMode":"hybrid"})["session_id"]
        mem = eng._session.memory
        self.assertEqual(mem.mode, "hybrid")
        seed(mem)
        for s, c in [(sid, "other"), ("old", "page"), (sid, None)]:
            with self.assertRaises(LiveError):
                eng.prepare_memory(["之前那句唱什么"], s, c)
        eng.prepare_memory([NEW["events"][0]["text"]], sid, "page")
        wait_cache(mem)
        self.assertEqual(len(mem.export()["events"]), 7)
        eng._session.turn_seq = 7
        result = eng.turn(NEW, CFG, session_id=sid, client_id="page")
        self.assertTrue(result["ok"])
        self.assertEqual(result["memory_report"], {"state": "ready", "sources": [1]})
        self.assertIn("前方请掉头", llm.calls[-1][-1]["content"])
        self.assertTrue(eng.stop("done", session_id=sid)["ended"])
        self.assertTrue(mem.vectors.closed)
