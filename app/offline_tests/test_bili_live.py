"""Isolated Open Live lifecycle, WebSocket framing and moderation tests."""

import json
import os
import threading
import unittest
import urllib.error
import urllib.request
import zlib
from unittest.mock import Mock, patch

from fake_providers import ensure_isolated_env, install_network_guard

ensure_isolated_env()
install_network_guard()

import bili_live as b  # noqa: E402
import console_server  # noqa: E402


def event(mid="one", kind="DM", **kwargs):
    data = dict(msg_id=mid, room_id=10001, uname="小路", open_id="private-user", msg="到站啦")
    data.update(kwargs)
    return dict(cmd=b.PREFIX + kind, data=data)


class Events(unittest.TestCase):
    def setUp(self):
        self.box = b.Inbox(10001)

    def test_identity_and_replay(self):
        for message in [event(), event(), event("two"), event("three", open_id="second")]:
            self.box.accept(message, 100)
        items = [item for _, item, _ in self.box.items.values()]
        self.assertEqual(len(items), 3)
        self.assertEqual(items[0]["viewer_id"], items[1]["viewer_id"])
        self.assertNotEqual(items[0]["viewer_id"], items[2]["viewer_id"])
        self.assertNotIn("private-user", json.dumps(items))
        another = b.Inbox(10001)
        another.accept(event(), 100)
        self.assertNotEqual(
            items[0]["viewer_id"], next(iter(another.items.values()))[1]["viewer_id"]
        )

    def test_scope_age_and_type(self):
        for message in [
            event(room_id=1),
            event(kind="DM_MIRROR"),
            event("old", timestamp=50),
            event("emoji", dm_type=1),
            event("gift", "SEND_GIFT"),
            event("like", "LIKE"),
        ]:
            self.box.accept(message, 100)
        self.assertFalse(self.box.items)
        self.assertEqual(self.box.counts["gift"], 1)

    def test_sc_withdrawal_expiration(self):
        self.box.accept(event("sc", "SUPER_CHAT", rmb=30, message_id=9, message="赶上了吗"), 100)
        _, item, _ = next(iter(self.box.items.values()))
        self.assertEqual((item["kind"], item["amount"]), ("paid", 30))
        self.box.accept(event("del", "SUPER_CHAT_DEL", message_ids=[9, 10]), 101)
        self.box.accept(event("late", "SUPER_CHAT", message_id=10, message="撤回"), 102)
        self.assertFalse(self.box.items)
        self.box.accept(event(), 103)
        self.box.expire(134)
        self.assertFalse(self.box.items)

    def test_bound_and_paid_priority(self):
        self.box.accept(event("sc", "SUPER_CHAT", message_id=3, message="提问"), 100)
        for i in range(80):
            self.box.accept(event(str(i)), 100)
        self.assertEqual(len(self.box.items), 40)
        self.assertEqual(self.box.counts["overflow"], 41)
        self.assertEqual(next(iter(self.box.items.values()))[1]["kind"], "paid")

    def test_protocol(self):
        payload = b.packet(5, b"{}") + b.packet(3)
        compressed = zlib.compress(payload)
        compressed = b.HEADER.pack(len(compressed) + 16, 16, 2, 5, 1) + compressed
        self.assertEqual(list(b.unpack(compressed)), [(5, b"{}"), (3, b"")])
        for broken in (b"", b"x", b.packet(5, b"{}")[:-1], bytes(16), compressed[:-1]):
            with self.assertRaises(ValueError):
                list(b.unpack(broken))

    def test_signature_consistency(self):
        with (
            patch.object(b.time, "time", return_value=1000),
            patch.object(b.uuid, "uuid4", return_value="test"),
        ):
            first = b.headers(b"{}", "id", "dummy")
            self.assertEqual(first, b.headers(b"{}", "id", "dummy"))
            self.assertNotEqual(
                first["Authorization"], b.headers(b"[]", "id", "dummy")["Authorization"]
            )
            self.assertEqual(first["x-bili-content-md5"], "99914b932bd37a50b983c5e7c90ae93b")


class Lifecycle(unittest.TestCase):
    def setUp(self):
        self.bridge = b.Bridge()
        self.addCleanup(self.bridge.close)

    def send(self, action, **fields):
        return self.bridge.handle(dict(client="control-A", action=action, **fields))

    def test_demo_only_once(self):
        with patch.object(b, "post", side_effect=AssertionError):
            item = self.send("demo")["items"][0]
            self.assertFalse(self.bridge.handle(dict(client="control-B", action="poll"))["ok"])
            self.assertTrue(self.send("pick", key=item["key"])["ok"])
            self.assertFalse(self.send("pick", key=item["key"])["ok"])
            self.send("stop")
            self.assertFalse(self.send("poll")["items"])

    def test_missing_credentials(self):
        with patch.dict(os.environ, {k: "" for k in b.ENV}), patch.object(b, "post") as api:
            self.assertFalse(self.send("connect")["ok"])
            api.assert_not_called()

    def test_live_mock_and_disconnect(self):
        socket = Mock()
        sent = threading.Event()
        packets = [b.packet(8, b'{"code":0}'), b.packet(5, json.dumps(event()).encode())]

        def read():
            if packets:
                return packets.pop(0)
            sent.set()
            self.bridge.cancel.wait(0.5)
            raise b.websocket.WebSocketTimeoutException()

        socket.recv.side_effect = read
        start = dict(
            game_info=dict(game_id="mock-game"),
            anchor_info=dict(room_id=10001),
            websocket_info=dict(wss_link=["wss://example.invalid/sub"], auth_body="example"),
        )
        with (
            patch.dict(os.environ, {k: "123" for k in b.ENV}),
            patch.object(b, "post", return_value=start) as post,
            patch.object(b.websocket, "create_connection", return_value=socket),
        ):
            self.send("connect")
            self.assertTrue(sent.wait(2))
            s = self.send("poll")
            self.assertEqual(s["items"][0]["text"], "到站啦")
            self.assertEqual(socket.send_binary.call_args.args[0], b.packet(7, b"example"))
            self.send("stop")
            self.bridge.close()
            self.assertEqual([x.args[0] for x in post.call_args_list], ["start", "end"])
            self.assertFalse(self.send("poll")["items"])

    def test_http_requires_console_token(self):
        srv = console_server.create_server()
        self.addCleanup(srv.server_close)
        worker = threading.Thread(target=srv.serve_forever, daemon=True)
        worker.start()
        self.addCleanup(srv.shutdown)
        url = f"http://127.0.0.1:{srv.server_port}/api/bili"
        opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
        with self.assertRaises(urllib.error.HTTPError) as err:
            opener.open(url, b"{}", timeout=2)
        self.assertEqual(err.exception.code, 401)

    def test_game_heartbeat_and_stream_end(self):
        # Advance the protocol clock without waiting or using the network.
        bridge = self.bridge
        clock = Mock()
        clock.monotonic.return_value = 1
        clock.time.return_value = 100
        bridge.last = 1
        sock = Mock()
        auth = b.packet(8, b'{"code":0}')

        def response():
            if clock.monotonic() == 1:
                clock.monotonic.return_value = 22
                bridge.last = 22
                return auth
            return b.packet(5, json.dumps(event(kind="LIVE_END")).encode())

        sock.recv.side_effect = response
        data = dict(
            game_info={"game_id": "current"},
            anchor_info={"room_id": 10001},
            websocket_info={"wss_link": ["wss://example.invalid/sub"], "auth_body": "test"},
        )
        with (
            patch.dict(os.environ, {k: "123" for k in b.ENV}),
            patch.object(b, "post", return_value=data) as api,
            patch.object(b, "time", clock),
            patch.object(b.websocket, "create_connection", return_value=sock),
        ):
            bridge.run()
            self.assertEqual([x.args[0] for x in api.call_args_list], ["start", "heartbeat", "end"])
            self.assertEqual(api.call_args_list[1].args[1], {"game_id": "current"})
            sock.send_binary.assert_called_with(b.packet(2))
            self.assertIsNone(bridge.box)

    def test_no_live_secret_in_errors(self):
        data = dict(
            game_info={"game_id": "current"},
            anchor_info={"room_id": 10001},
            websocket_info={"wss_link": ["ws://invalid/"], "auth_body": "private-value"},
        )
        with (
            patch.dict(os.environ, {k: "123" for k in b.ENV}),
            patch.object(b, "post", side_effect=[data, RuntimeError("private-value")]) as api,
            patch.object(b.websocket, "create_connection") as ws,
        ):
            self.bridge.run()
            ws.assert_not_called()
            self.assertEqual(api.call_count, 2)
            state = self.send("poll")
            self.assertIn("未确认", state["status"])
            self.assertNotIn("private-value", json.dumps(state))
