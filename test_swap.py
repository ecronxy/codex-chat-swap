"""Regression cases for session lifetime, concurrent turns and account updates."""

import asyncio
import json
from types import SimpleNamespace
import time
import unittest
from unittest.mock import AsyncMock, Mock, patch
import uuid

from codex_chat_swap import MARKER, LauncherPool, ManualBridge, serve_until_hangup
from swap_transport import CHUNK, FRAGMENT, FlowControlledOutbox, encode
from xswap.core.errors import LiveError


def limits(used=10):
    return {"rateLimits": {"limitId": "codex", "primary": {
        "usedPercent": used, "windowDurationMins": 300,
    }}}


def make_bridge():
    pool = SimpleNamespace(names=["main", "second"])
    bridge = ManualBridge(pool, [], {}, socket=None)
    bridge.initialized = True
    bridge.booting = False
    bridge.checked_at = time.monotonic()
    bridge.current_id = "main-id"
    bridge.process = SimpleNamespace(stdin=SimpleNamespace(write=Mock(), drain=AsyncMock()))
    return bridge


async def start(bridge, thread, key):
    params = {"threadId": thread, "model": "model", "input": [{"text": "x" * 10000}]}
    await bridge.on_client({"id": key, "method": "turn/start", "params": params})
    return params


async def complete(bridge, thread, failed=False):
    turn = ({"status": "failed", "error": {"codexErrorInfo": "usageLimitExceeded"}}
            if failed else {"status": "completed"})
    await bridge.on_server({"method": "turn/completed", "params": {"threadId": thread, "turn": turn}})


class StateTest(unittest.IsolatedAsyncioTestCase):
    async def test_input_only_sent_once_and_released(self):
        bridge = make_bridge()
        params = await start(bridge, "chat", 1)
        wire = bridge.process.stdin.write.call_args_list[-2].args[0]
        self.assertEqual(json.loads(wire)["params"], params)
        self.assertNotIn("input", bridge.starts["chat"])
        await bridge.on_server({"id": 1, "result": {}})
        await complete(bridge, "chat")
        self.assertFalse(bridge.starts or bridge.client_requests or bridge.active)

    async def test_rejected_start_interrupt_and_close(self):
        bridge = make_bridge()
        await start(bridge, "a", 1)
        await bridge.on_server({"id": 1, "error": {"code": -1}})
        self.assertFalse(bridge.active or bridge.starts)
        await start(bridge, "b", 2)
        await bridge.on_client({"method": "turn/interrupt", "params": {"threadId": "b"}})
        self.assertNotIn("b", bridge.starts)
        bridge.loaded_threads.add("b")
        await bridge.on_server({"method": "thread/closed", "params": {"threadId": "b"}})
        self.assertFalse(bridge.loaded_threads or bridge.active or bridge.client_requests)

    async def test_failed_continuation_does_not_repeat_input(self):
        bridge = make_bridge()
        await start(bridge, "chat", 1)
        await bridge.on_server({"id": 1, "result": {}})
        bridge.last_quota = limits(100)
        bridge.choose = AsyncMock(return_value=True)
        bridge.rpc = AsyncMock(return_value={})
        await complete(bridge, "chat", failed=True)
        await asyncio.gather(*bridge.tasks)
        method, params = bridge.rpc.await_args.args
        self.assertEqual(method, "turn/start")
        self.assertEqual(params["model"], "model")
        self.assertIn("Continue", params["input"][0]["text"])
        self.assertNotIn("input", bridge.starts["chat"])
        await complete(bridge, "chat")
        self.assertFalse(bridge.failed or bridge.attempted or bridge.attempted_ids or bridge.starts)

    async def test_unavailable_retry_releases_state(self):
        bridge = make_bridge()
        await start(bridge, "t", 1)
        await bridge.on_server({"id": 1, "result": {}})
        bridge.last_quota = limits(100)
        bridge.choose = AsyncMock(return_value=False)
        await complete(bridge, "t", failed=True)
        await asyncio.gather(*bridge.tasks)
        self.assertFalse(bridge.failed or bridge.starts or bridge.attempted)

    async def test_internal_rpc_timeouts_do_not_leak_into_tui(self):
        bridge = make_bridge()
        with self.assertRaises(TimeoutError):
            await bridge.rpc("account/read", {}, timeout=.001)
        request = json.loads(bridge.process.stdin.write.call_args_list[-2].args[0])
        await bridge.on_server({"id": request["id"], "result": {"test": 1}})
        self.assertTrue(bridge.outbox.empty())
        self.assertFalse(bridge.requests)

    async def test_temporary_chat_does_not_steal_resume_target(self):
        bridge = make_bridge()
        foreground, title = str(uuid.uuid4()), str(uuid.uuid4())
        for key, thread in enumerate((foreground, title)):
            await bridge.on_client({"id": key, "method": "thread/start", "params": {}})
            await bridge.dispatch_frame(encode({"id": key, "result": {
                "thread": {"id": thread, "ephemeral": thread == title},
            }}))
        await start(bridge, title, 3)
        self.assertEqual(bridge.resume_thread, foreground)
        await bridge.on_server({"method": "thread/closed", "params": {"threadId": title}})
        self.assertEqual(bridge.loaded_threads, {foreground})
        self.assertFalse(bridge.ephemeral)
        await bridge.on_client({"id": 5, "method": "thread/unsubscribe", "params": {"threadId": foreground}})
        await bridge.dispatch_frame(encode({"id": 5, "result": {"status": "unsubscribed"}}))
        self.assertFalse(bridge.loaded_threads or bridge.unsubscribe_requests)
        self.assertEqual(bridge.resume_thread, foreground)

    async def test_swap_rejected_for_busy_thread(self):
        bridge = make_bridge()
        bridge.loaded_threads.add("t")
        bridge.active.add("t")
        await bridge.on_client({"method": "thread/shellCommand", "id": 1,
                                "params": {"threadId": "t", "command": MARKER}})
        self.assertIn("current turn", (await bridge.outbox.get())["error"]["message"])
        bridge.process.stdin.write.assert_not_called()

    async def test_swap_waits_for_other_turns(self):
        bridge = make_bridge()
        bridge.loaded_threads.add("t")
        bridge.active.update({"a", "b"})
        bridge.pool.prepare = Mock(return_value=({"chatgptAccountId": "second-id"}, limits()))
        bridge.install = AsyncMock()
        task = asyncio.create_task(bridge.swap(8, "t"))
        await asyncio.sleep(0)
        await complete(bridge, "a")
        self.assertFalse(task.done())
        await complete(bridge, "b")
        await asyncio.wait_for(task, 1)
        bridge.install.assert_awaited_once()
        self.assertEqual((await bridge.outbox.get())["method"], "turn/completed")
        await bridge.outbox.get()
        self.assertEqual((await bridge.outbox.get())["method"], "account/rateLimits/updated")
        self.assertEqual(await bridge.outbox.get(), {"result": {}, "id": 8})

    async def test_active_server_serves_fresh_limits(self):
        bridge = make_bridge()
        bridge.checked_at = 0
        bridge.rpc = AsyncMock(return_value=limits(100))
        bridge.choose = AsyncMock()
        await bridge.before_turn("model")
        bridge.rpc.assert_awaited_once()
        bridge.choose.assert_awaited_once_with({"main"}, "model")
        await bridge.on_client({"id": 6, "method": "account/rateLimits/read", "params": {}})
        await bridge.dispatch_frame(encode({"id": 6, "result": limits(35)}))
        self.assertFalse(bridge.quota_reads)
        self.assertEqual(bridge.five_hour_remaining(bridge.last_quota), 65)
        await bridge.before_turn("model")
        bridge.rpc.assert_awaited_once()
        bridge.choose.assert_awaited_once()

    async def test_rate_limit_failure_does_not_stall_every_turn(self):
        bridge = make_bridge()
        bridge.checked_at = 0
        bridge.rpc = AsyncMock(side_effect=TimeoutError)
        await bridge.before_turn()
        await bridge.before_turn()
        bridge.rpc.assert_awaited_once()

    async def test_older_account_reply_cannot_replace_current_quota(self):
        bridge = make_bridge()
        await bridge.on_client({"id": 9, "method": "account/rateLimits/read", "params": {}})
        bridge.current_id = "second-id"
        bridge.last_quota = limits(30)
        await bridge.dispatch_frame(encode({"id": 9, "result": limits(100)}))
        self.assertEqual(bridge.last_quota, limits(30))
        self.assertEqual(await bridge.outbox.get(), {"id": 9, "result": limits(30)})

    async def test_old_quota_reply_when_new_quota_is_unknown(self):
        bridge = make_bridge()
        await bridge.on_client({"id": 9, "method": "account/rateLimits/read", "params": {}})
        bridge.current_id = "second-id"
        bridge.last_quota = None
        await bridge.dispatch_frame(encode({"id": 9, "result": limits(100)}))
        reply = await bridge.outbox.get()
        self.assertEqual(reply["id"], 9)
        self.assertIn("error", reply)
        self.assertIsNone(bridge.last_quota)
        self.assertFalse(bridge.quota_reads)

    async def test_duplicate_account_is_skipped(self):
        bridge = make_bridge()
        bridge.pool.names.append("third")
        bridge.loaded_threads.add("t")
        bridge.verified_identity = "main@example.invalid"
        bridge.pool.prepare = Mock(side_effect=[
            ({"chatgptAccountId": "main-id", "accessToken": "fake"}, limits()),
            ({"chatgptAccountId": "third-id"}, limits()),
        ])
        bridge.install = AsyncMock()
        with patch("codex_chat_swap.token_emails", return_value={"main@example.invalid"}):
            await bridge.swap(8, "t")
        self.assertEqual(bridge.install.await_args.args[0], "third")
        await bridge.outbox.get()
        self.assertEqual(await bridge.outbox.get(), {"id": 8, "result": {}})


class TransportTest(unittest.IsolatedAsyncioTestCase):
    async def test_byte_budget_stops_reader_before_message_limit(self):
        bridge = make_bridge()
        bridge.outbox = FlowControlledOutbox(16, 200)
        bridge.emit = bridge.outbox.put_nowait
        big = encode({"method": "item/agentMessage/delta", "params": {"text": "x" * 300}})
        await bridge.dispatch_frame(big)
        task = asyncio.create_task(bridge.dispatch_frame(b'{"id":2,"result":{}}'))
        await asyncio.sleep(0)
        self.assertFalse(task.done())
        self.assertEqual(await bridge.outbox.get_frame(), big)
        await asyncio.wait_for(task, 1)
        self.assertEqual(await bridge.outbox.get(), {"id": 2, "result": {}})
        self.assertEqual(bridge.outbox.pending_bytes, 0)

    async def test_split_lines_and_unmodified_large_history(self):
        bridge = make_bridge()
        stdout = bridge.process.stdout = asyncio.StreamReader(limit=4096)
        payload = {"id": 331, "result": {"text": "Привет 🌏" * CHUNK}}
        data = encode(payload)
        for i in range(0, len(data), 8191):
            stdout.feed_data(data[i:i + 8191])
        stdout.feed_data(b'\n{"method":"turn/started","params":{"threadId":"t"}}\n')
        stdout.feed_eof()
        with self.assertRaisesRegex(LiveError, "exited"):
            await bridge.server_reader()
        self.assertEqual(await bridge.outbox.get_frame(), data)
        self.assertEqual(bridge.active, {"t"})

    async def test_broken_json_fails_without_logging_input(self):
        bridge = make_bridge()
        with self.assertRaisesRegex(LiveError, "^invalid app-server protocol message$"):
            await bridge.dispatch_frame(b'not valid: private')

    async def test_large_data_single_fragmented_text_message(self):
        bridge = make_bridge()
        payload = {"result": {"data": "а" * FRAGMENT}}
        sent = []
        async def send(chunks, *, text):
            self.assertTrue(text)
            sent.append(json.loads(b"".join(chunks)))
            raise EOFError
        bridge.socket = SimpleNamespace(send=send)
        bridge.emit(payload)
        with self.assertRaises(EOFError):
            await bridge._write()
        self.assertEqual(sent, [payload])
        self.assertEqual(bridge.outbox.pending_bytes, 0)

    async def test_real_websocket_fragmentation_and_filtering(self):
        import tempfile
        from pathlib import Path
        from websockets.asyncio.client import unix_connect
        from websockets.asyncio.server import unix_serve

        bridge = make_bridge()
        payload = {"id": 42, "result": {"text": "аб🌏" * (FRAGMENT + 1)}}
        finished = asyncio.Event()
        async def handler(ws):
            bridge.socket = ws
            bridge.emit(payload)
            try:
                await bridge.client_reader()
            finally:
                finished.set()

        with tempfile.TemporaryDirectory() as home:
            sock = str(Path(home) / "mock.sock")
            async with unix_serve(handler, sock, compression=None):
                async with unix_connect(sock, compression=None, max_size=8 * 1024**2) as ws:
                    result = await asyncio.wait_for(ws.recv(), 6)
                    self.assertIsInstance(result, str)
                    self.assertEqual(json.loads(result), payload)
                    await ws.send(json.dumps({"id": 43, "method": "thread/list",
                                              "params": {"currentAccountOnly": True}}))
                    async with asyncio.timeout(3):
                        while not bridge.process.stdin.write.called:
                            await asyncio.sleep(.01)
                    body = bridge.process.stdin.write.call_args_list[-2].args[0]
                    self.assertFalse(json.loads(body)["params"]["currentAccountOnly"])
                await asyncio.wait_for(finished.wait(), 2)
        self.assertIsNone(bridge._client_source)
        self.assertIsNone(bridge._server_source)

    async def test_filtered_list_is_never_replaced_by_original_bytes(self):
        bridge = make_bridge()
        bridge.list_requests.add(13)
        bridge.available_threads = lambda _: {"id": 13, "result": {"data": []}}
        original = {"id": 13, "result": {"data": [{"id": "busy"}]}}
        await bridge.dispatch_frame(encode(original))
        self.assertEqual((await bridge.outbox.get())["result"]["data"], [])
        self.assertNotIn(13, bridge.list_requests)

    async def test_multiline_input_stays_one_stdio_line(self):
        bridge = make_bridge()
        request = {"method": "thread/read", "id": 44, "params": {"threadId": "id"}}
        await bridge.receive_frame(json.dumps(request, indent=2).encode())
        data = b"".join(call.args[0] for call in bridge.process.stdin.write.call_args_list)
        self.assertEqual(data.count(b"\n"), 1)
        self.assertEqual(json.loads(data), request)
        self.assertIsNone(bridge._client_source)

    async def test_disconnect_while_stdout_is_full_reaps_process(self):
        import sys
        class Disconnect:
            def __init__(self):
                self.closing = asyncio.Event()
            async def __aiter__(self):
                await self.closing.wait()
                return
                yield
            async def send(self, data, **kwargs):
                await asyncio.sleep(.05)
                self.closing.set()
                await asyncio.Event().wait()

        code = ('import sys\n'
                'line = b\'{"method":"item/delta","params":{"data":"\' + b"x"*64000 + b\'"}}\\n\'\n'
                'while True: sys.stdout.buffer.write(line)\n')
        bridge = ManualBridge(SimpleNamespace(names=["main"]), [sys.executable, "-c", code],
                              {}, socket=Disconnect())
        bridge.booting = False
        await asyncio.wait_for(bridge.run(), 6)
        self.assertIsNotNone(bridge.process.returncode)
        self.assertTrue(bridge.stopping)
        self.assertEqual(bridge.outbox.pending_bytes, 0)
        self.assertTrue(bridge.outbox.empty())


class HangupTest(unittest.IsolatedAsyncioTestCase):
    async def test_terminal_hangup_waits_for_cleanup(self):
        import signal
        loop = asyncio.get_running_loop()
        done = asyncio.Event()
        async def service():
            try:
                await asyncio.Event().wait()
            finally:
                await asyncio.sleep(0)
                done.set()

        with patch.object(loop, "add_signal_handler") as register, \
                patch.object(loop, "remove_signal_handler") as remove, \
                patch("codex_chat_swap.codex_cli.serve_cli", side_effect=service):
            wrapper = asyncio.create_task(serve_until_hangup())
            await asyncio.sleep(0)
            sig, callback = register.call_args.args
            self.assertEqual(sig, signal.SIGHUP)
            callback()
            callback()
            self.assertEqual(await asyncio.wait_for(wrapper, 1), 129)
            self.assertTrue(done.is_set())
            remove.assert_called_once_with(signal.SIGHUP)


class PoolTest(unittest.TestCase):
    def make_pool(self):
        pool = LauncherPool.__new__(LauncherPool)
        pool.starting = True
        pool.homes = {"test": "/test"}
        pool.manager = Mock()
        pool.manager.auth_failure.return_value = None
        pool.credentials = Mock(return_value={"chatgptAccountId": "test"})
        return pool

    @patch("xswap.manager.identity", return_value="test")
    @patch("xswap.providers.codex.live.AccountPool.prepare")
    def test_only_first_valid_local_login_skips_extra_process(self, prepare, identity):
        pool = self.make_pool()
        self.assertEqual(pool.prepare("test", require_quota=False),
                         ({"chatgptAccountId": "test"}, None))
        prepare.assert_not_called()
        pool.prepare("test", require_quota=False)
        prepare.assert_called_once_with("test", require_quota=False)

    @patch("xswap.manager.identity", return_value="test")
    @patch("xswap.providers.codex.live.AccountPool.prepare")
    def test_expired_login_uses_original_refresh(self, prepare, identity):
        pool = self.make_pool()
        pool.credentials.side_effect = LiveError("expired")
        pool.prepare("test", require_quota=False)
        prepare.assert_called_once_with("test", require_quota=False)

    @patch("xswap.manager.identity", return_value="test")
    @patch("xswap.providers.codex.live.AccountPool.prepare")
    def test_rejected_login_not_reused(self, prepare, identity):
        pool = self.make_pool()
        pool.manager.auth_failure.return_value = True
        pool.prepare("test", require_quota=False)
        pool.credentials.assert_not_called()
        prepare.assert_called_once_with("test", require_quota=False)
