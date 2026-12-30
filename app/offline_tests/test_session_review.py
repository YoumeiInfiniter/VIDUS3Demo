"""Exercise the local review reader against fictional archived shows and a fake engine."""
import http.client
import json
from pathlib import Path
import tempfile
import threading
from types import SimpleNamespace
import unittest

from test_live_pipeline_v01 import EngineTestBase, wait_until
import console_server
from memory_replay import focus
import session_review as review


class ArchiveTests(unittest.TestCase):
    key = '20261229093000-show'
    body = dict(show=key, n=1, version=0, status="有问题", tag="台词", text="漏掉前面的更正")

    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        self.folder = self.root / self.key
        self.folder.mkdir()
        self.write("session", dict(session_id="show", turns=1, ended=True, credits_cost=41,
                                   show_config={"themeTitle": "返乡路上", "private": "不可见"}))
        self.write("memory", dict(show_id="show", events=[
            dict(id=1, kind="normal", inputs=[dict(speaker="小安", text="赶上车了", viewer_id="不可见")],
                 status="sent", host="好险！")]))
        self.logs([dict(event="playback_end", playback_status="sent", history_written=True,
                        original_audio_s=4.6, action_report=dict(status="sent",offset_ms=-31)),
                   dict(event="turn", kind="normal", say="好险！", timings={"total_to_play_s": 3})])

    def test_interrupted_whole_reserve_keeps_write_lead_without_claiming_a_final_packet(self):
        self.write("memory", dict(show_id="show", events=[
            dict(id=1, kind="normal", status="interrupted", inputs=[dict(speaker="小安", text="赶上车了")])]))
        self.logs([dict(event="turn_context", turn=1),
                   dict(event="turn", kind="normal", say="还好赶上了回家的车"),
                   dict(event="playback_end", playback_status="interrupted", history_written=False,
                        pacing=dict(reserve_mode="whole", reserve_target_ms=460,
                                    write_lead_ms=455, last_lead_ms=None))])
        turn, = self.read()["turns"]
        self.assertEqual(turn["status"], "interrupted")
        self.assertFalse(turn["written"])
        self.assertEqual(turn["playback"]["reserveMode"], "whole")
        self.assertEqual(turn["playback"]["writeLead"], 455)
        self.assertIsNone(turn["playback"]["lead"])

    def write(self, name, data):
        (self.folder / (name+".json")).write_text(json.dumps(data), encoding="utf-8")

    def logs(self, rows):
        path = self.folder / 'events.jsonl'
        path.write_text(''.join(json.dumps(dict(session_id="show", turn_id="t") | r)+'\n' for r in rows))

    def read(self):
        return review.detail(self.root, self.key)

    def test_motion_timeline_is_scoped_and_does_not_create_phantom_turns(self):
        self.assertEqual(self.read()["motions"], [])
        cue = dict(event="motion_decision",number=1,elapsed_s=6.0,source="idle",family="lean",
                   status="sent",reason="allowed",coordinated=True,private="不可见")
        self.logs([cue,dict(cue,session_id="other",number=2),
                   dict(cue,source="thinking",status="skipped",reason="repeat",number=3,
                        elapsed_s=8.1,previous=1,gap=2.1,turn=1)])
        data=self.read()
        self.assertEqual(len(data["turns"]),1)
        self.assertNotIn("不可见",str(data["motions"]))
        self.assertEqual([r["number"] for r in data["motions"]],[1,3])
        self.assertEqual(data["motions"][1]["previous"],1)

    def test_legacy_alignment_and_mismatch(self):
        v = self.read()
        self.assertNotIn("不可见", str(v))
        t, = v["turns"]
        self.assertTrue(t["inferred"] and t["written"])
        self.assertIsNone(t["context"])
        self.assertEqual((t["motion"], t["offset"], t["audio"]), ("sent", -31, 4.6))
        self.assertEqual(t["timings"]["total_to_play_s"], 3)
        self.logs([dict(event="turn", kind="normal", say="另一轮"),
                   dict(event="playback_end", playback_status="sent")])
        self.assertFalse(any(t["inputs"] and t["say"] == "另一轮" for t in self.read()["turns"]))

    def test_early_failure_and_interruption_never_imply_success(self):
        self.logs([dict(event="turn_context", turn=1, record=False, used=[dict(id=2,text="隐藏")]),
                   dict(event="playback_end", playback_status="interrupted", history_written=False),
                   dict(event="turn_context", turn=2, turn_id="b", refs=[dict(source=1)]),
                   dict(event="turn_error", turn_id="b", error="隐藏")])
        v = self.read()
        a,b = v["turns"]
        self.assertEqual((a["status"], a["written"], b["status"]), ("interrupted",False,"failed"))
        self.assertEqual(b["refs"][0]["source"],1)
        self.assertNotIn("隐藏", str(v))

    def test_broken_cross_show_or_missing_files(self):
        self.write("memory", dict(show_id="else", events=[dict(id=1, host="别场")]))
        self.logs([dict(event="turn", session_id="else", say="别场")])
        with (self.folder / "events.jsonl").open("ab") as f:
            f.write(b'{')
        self.assertEqual(self.read()["turns"], [])
        (self.folder / "events.jsonl").unlink()
        self.assertTrue(self.read()["warnings"])
        self.write("session", dict(session_id="other"))
        self.assertEqual(review.catalog(self.root), dict(shows=[], skipped=1))

    def test_invalid_and_symlink_paths(self):
        for key in ["../"+self.key, "/tmp", self.key+"/.."]:
            with self.assertRaises(ValueError):
                review.detail(self.root, key)
        alias = '20261229093000-other'
        (self.root / alias).symlink_to(self.folder)
        self.assertEqual(len(review.catalog(self.root)["shows"]), 1)
        with self.assertRaises(ValueError):
            review.detail(self.root, alias)
        (self.folder / "review.json").symlink_to(self.folder / "memory.json")
        with self.assertRaises(ValueError):
            review.save_note(self.root, self.body)

    def test_notes_versioning_and_preserving_archives(self):
        before = {p:p.read_bytes() for p in self.folder.iterdir()}
        for invalid in [dict(n=99),dict(tag="未知"),dict(text="长"*2001)]:
            with self.assertRaises(ValueError):
                review.save_note(self.root, self.body | invalid)
        self.assertEqual(review.save_note(self.root, self.body)["version"], 1)
        self.assertIsNone(review.save_note(self.root, self.body | dict(text="过期")))
        self.assertEqual(self.read()["feedback"]["1"]["text"], self.body["text"])
        self.assertTrue(all(p.read_bytes()==v for p,v in before.items()))
        self.write("review", {})
        with self.assertRaises(ValueError):
            review.save_note(self.root, self.body)

    def test_loopback_auth_and_update_conflict(self):
        srv = console_server.create_server(engine=SimpleNamespace(_archive_dir=self.root))
        self.addCleanup(srv.server_close)
        thread = threading.Thread(target=srv.serve_forever, daemon=True)
        thread.start()
        self.addCleanup(srv.shutdown)

        def send(path, auth=True, post=False):
            c = http.client.HTTPConnection(*srv.server_address, timeout=3)
            try:
                headers = {"X-Console-Token": console_server.LOCAL_TOKEN} if auth else {}
                c.request("POST" if post else "GET", path, json.dumps(self.body) if post else None, headers)
                response = c.getresponse()
                return response.status, response.read()
            finally:
                c.close()

        self.assertEqual(send("/api/review",False)[0],401)
        self.assertEqual(send("/api/review/note",False,True)[0],401)
        self.assertEqual(send("/api/review?show=../")[0],404)
        self.assertEqual(send("/api/review?show="+self.key)[0],200)
        code, page = send("/review.html",False)
        self.assertEqual(code,200)
        self.assertNotIn(b"aliyun-rtc",page)
        self.assertEqual(send("/api/review/note",post=True)[0],200)
        self.assertEqual(send("/api/review/note",post=True)[0],409)


class DispatchTests(EngineTestBase):
    def test_frame_report_is_bound_to_session_client_and_last_turn(self):
        eng, _, _, _, root = self.make(streaming_tts=True)
        sid = eng.start(request_id="s", client_id="p")["session_id"]
        eng.turn(focus("小雨", "车到站了"), {}, session_id=sid, turn_id="t", request_id="q")
        self.assertTrue(wait_until(lambda: eng.playback_state()["last"] is not None))
        sample = dict(session_id=sid, client_id="p", turn_id="t", callbacks=19, max_ms=559,
                      gaps=1, presentation_ms=543, callback_lag_ms=16, extra="不留原文",
                      tcp_requested=True, receive_gap_ms=562)
        for bad in [dict(session_id="old"), dict(client_id="other"), dict(turn_id="old"),
                    dict(tcp_requested="1"), dict(receive_gap_ms=-1),
                    dict(callback_lag_ms=-1), dict(presentation_ms=True), dict(callbacks=True), dict(gaps=80), dict(max_ms=-1)]:
            self.assertFalse(eng.report_viewer_frames(sample | bad))
        self.assertTrue(eng.report_viewer_frames(sample))
        self.assertFalse(eng.report_viewer_frames(sample))
        self.assertTrue(eng.stop("done",session_id=sid)["ended"])
        archives = root/"rec"/"场次"
        folder = next(archives.glob("*-"+sid))
        row, = review.detail(archives,folder.name)["turns"]
        self.assertEqual(row["playback"]["frameGap"],559)
        self.assertEqual(row["playback"]["presentation"],543)
        self.assertEqual(row["playback"]["callbackLag"],16)
        self.assertIs(row["playback"]["tcpRequested"],True)
        self.assertEqual(row["playback"]["receiveGap"],562)
        self.assertEqual(row["playback"]["reserve"],0)
        self.assertIsNotNone(row["playback"]["write"])
        self.assertEqual(row["playback"]["gaps"],1)
        self.assertNotIn("不留原文",(folder/"events.jsonl").read_text())

    def test_candidate_text_is_opt_in_and_never_part_of_llm_or_memory(self):
        for record in [False, True]:
            with self.subTest(record=record):
                eng, _, llm, _, root = self.make()
                sid = eng.start(request_id="start",client_id="page")["session_id"]
                f = focus("小安","还要不要上去打招呼？")
                f["events"][0]["id"] = 2
                f["room"] = dict(mode="linked",now=8,events=[
                    dict(id=1,t=5,kind="normal",speaker="小安",text="他在排队合照",status="pending")])
                f["review"] = dict(record=record,total=2,picks=[dict(id=1,why="同昵称接话")],
                                   nearby=[dict(id=3,t=7,speaker="小周",text="我刚进来")])
                self.assertTrue(eng.turn(f,{},session_id=sid,request_id="probe",turn_id="t")["ok"])
                self.assertTrue(wait_until(lambda: eng.playback_state()["last"] is not None))
                self.assertIn("排队合照",str(llm.calls))
                self.assertNotIn("我刚进来",str(llm.calls))
                self.assertNotIn("我刚进来",str(eng._session.memory.export()))
                self.assertTrue(eng.stop("done",session_id=sid)["ended"])
                archives = root/"rec"/"场次"
                key = next(archives.glob("*-"+sid)).name
                row, = review.detail(archives,key)["turns"]
                c = row["context"]
                self.assertEqual(c["primary"],[2])
                self.assertEqual(c["selected"][0]["why"],"同昵称接话")
                self.assertEqual("排队合照" in str(c),record)
                self.assertEqual("我刚进来" in str(c),record)
