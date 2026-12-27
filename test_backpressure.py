import asyncio
import json
import unittest
from types import SimpleNamespace
from codex_chat_swap import ManualBridge


class SlowSocket:
    def __init__(self):
        self.received = []
        self.done = asyncio.Event()

    async def __aiter__(self):
        await self.done.wait()
        return
        yield

    async def send(self, data, *, text=True):
        if len(self.received) % 100 == 0:
            await asyncio.sleep(.001)
        self.received.append(json.loads(data)["params"]["seq"])
        if len(self.received) == 20000:
            self.done.set()


class FlowTest(unittest.IsolatedAsyncioTestCase):
    async def test_burst(self):
        socket = SlowSocket()
        bridge = ManualBridge(SimpleNamespace(names=["test"]), [], {}, socket=socket)
        bridge.booting = False
        peak = 0
        async with asyncio.timeout(12), asyncio.TaskGroup() as group:
            group.create_task(bridge.client_reader())
            for i in range(20000):
                await bridge.on_server({"method": "test/event", "params": {"seq": i}})
                peak = max(peak, bridge.outbox.qsize())
        self.assertEqual(socket.received, list(range(20000)))
        self.assertLess(peak, bridge.outbox.maxsize)
        self.assertTrue(bridge.outbox.empty())
